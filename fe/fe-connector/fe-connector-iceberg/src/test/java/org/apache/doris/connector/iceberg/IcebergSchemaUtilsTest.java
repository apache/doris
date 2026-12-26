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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.thrift.TColumnType;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.schema.external.TField;
import org.apache.doris.thrift.schema.external.TFieldPtr;
import org.apache.doris.thrift.schema.external.TSchema;
import org.apache.doris.thrift.schema.external.TStructField;

import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.mapping.MappingUtil;
import org.apache.iceberg.mapping.NameMappingParser;
import org.apache.iceberg.types.EdgeAlgorithm;
import org.apache.iceberg.types.Types;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Tests for {@link IcebergSchemaUtils} — the T06 field-id schema dictionary. The dictionary is the highest-risk
 * P6.2 carrier: a wrong/missing field-id entry makes BE either silently read NULL/garbage for renamed columns
 * or DCHECK-abort the whole BE on a missing column (CI #969249). These tests assert the decoded thrift dictionary
 * against the legacy {@code ExternalUtil.initSchemaInfoFor{All,Pruned}Column} expectation — not class names —
 * since the parity is otherwise UT-invisible (only P6.6 docker e2e exercises BE). No Mockito; real
 * {@link InMemoryCatalog}.
 */
public class IcebergSchemaUtilsTest {

    private static final Schema SCHEMA = new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()),
            Types.NestedField.optional(3, "extra", Types.StringType.get()));

    // --- helpers ---

    private static Table createTable(String name, Schema schema, Map<String, String> props) {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("test", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db1"));
        return catalog.createTable(TableIdentifier.of("db1", name), schema, null, null, props);
    }

    private static Table createTable(String name, Schema schema) {
        return createTable(name, schema, Collections.emptyMap());
    }

    /** Build the dictionary for the given requested column names and return the single (-1) entry. */
    private static TSchema dict(Table table, String... requestedColumnNames) {
        // Mirror the production path (encodeSchemaEvolutionProp): thread the PRECISE isPresent() as
        // hasNameMapping (#65784), so a present-but-empty mapping is still authoritative.
        Optional<Map<Integer, List<String>>> nameMapping = IcebergSchemaUtils.extractNameMapping(table);
        return IcebergSchemaUtils.buildCurrentSchema(table.schema(), Arrays.asList(requestedColumnNames),
                nameMapping.orElse(Collections.emptyMap()), nameMapping.isPresent(), false);
    }

    /** Index the top-level fields of an entry by name (preserving order for ordering assertions). */
    private static Map<String, TField> topFields(TSchema schema) {
        Map<String, TField> byName = new LinkedHashMap<>();
        for (TFieldPtr ptr : schema.getRootField().getFields()) {
            byName.put(ptr.getFieldPtr().getName(), ptr.getFieldPtr());
        }
        return byName;
    }

    private static TField childByName(TField parent, String name) {
        for (TFieldPtr ptr : parent.getNestedField().getStructField().getFields()) {
            if (ptr.getFieldPtr().getName().equals(name)) {
                return ptr.getFieldPtr();
            }
        }
        throw new AssertionError("no nested field named " + name);
    }

    private static TFileScanRangeParams decode(String encoded) throws Exception {
        TFileScanRangeParams params = new TFileScanRangeParams();
        new TDeserializer(new TBinaryProtocol.Factory())
                .deserialize(params, Base64.getDecoder().decode(encoded));
        return params;
    }

    // --- the single-entry, -1-sentinel contract (legacy parity; the iceberg-vs-paimon divergence) ---

    @Test
    public void encodeProducesSingleMinusOneEntry() throws Exception {
        Table table = createTable("t1", SCHEMA);
        String encoded = IcebergSchemaUtils.encodeSchemaEvolutionProp(table, Arrays.asList("id", "name"));
        TFileScanRangeParams params = decode(encoded);

        // WHY: legacy iceberg sets current_schema_id = -1 and emits exactly ONE history_schema_info entry
        // (IcebergScanNode.createScanRangeLocations -> -1L); BE reads file field-ids from the file metadata and
        // matches them to this single table-side entry. MUTATION: emit per-committed-schema-id entries (the
        // paimon shape the HANDOFF planned) -> size != 1 -> red. MUTATION: a real schema id instead of -1 -> red.
        Assertions.assertTrue(params.isSetCurrentSchemaId());
        Assertions.assertEquals(-1L, params.getCurrentSchemaId());
        Assertions.assertEquals(1, params.getHistorySchemaInfoSize());
        Assertions.assertEquals(-1L, params.getHistorySchemaInfo().get(0).getSchemaId());
    }

    // --- top-level: iceberg field ids + lowercased names keyed off the requested columns ---

    @Test
    public void topLevelFieldsCarryIcebergFieldIdsAndLowercasedNames() {
        // buildCurrentSchema echoes the REQUESTED (pruned) column names VERBATIM as the dictionary's top-level
        // names so BE's StructNode keys match the scan slots; here lowercase requested names -> lowercase
        // top-level names. The field id is the iceberg field id (the rename-safe join key BE matches the file's
        // embedded ids against), read from table.schema() (iceberg reassigns ids on creation) proving the
        // dictionary carries ACTUAL field ids, not a fabricated/positional value. See
        // topLevelFieldsPreserveMixedCaseRequestedNames for the case-preserving (#65094) path.
        Schema mixed = new Schema(
                Types.NestedField.required(7, "ID", Types.IntegerType.get()),
                Types.NestedField.optional(9, "Name", Types.StringType.get()));
        Table table = createTable("mixed", mixed);
        Schema actual = table.schema();

        Map<String, TField> fields = topFields(dict(table, "id", "name"));

        Assertions.assertEquals(actual.caseInsensitiveFindField("id").fieldId(), fields.get("id").getId());
        Assertions.assertEquals(actual.caseInsensitiveFindField("name").fieldId(), fields.get("name").getId());
        // MUTATION: keep the iceberg case ("ID") -> the lowercase slot lookup misses -> red.
        Assertions.assertFalse(fields.containsKey("ID"));
        // Current semantics preserve Iceberg required/optional metadata so BE can reject a missing required
        // field without an initial default instead of silently filling NULL.
        Assertions.assertFalse(fields.get("id").isIsOptional());
        Assertions.assertTrue(fields.get("name").isIsOptional());
    }

    @Test
    public void topLevelFieldsPreserveMixedCaseRequestedNames() {
        // #65094 read-path alignment: post-cutover getColumnHandles (IcebergConnectorMetadata:579) and
        // parseSchema (:1708) KEEP the iceberg top-level case, so the requested (pruned) names reaching the
        // dictionary are case-PRESERVED. buildCurrentSchema must echo them VERBATIM (no re-lowercasing) so the
        // -1 entry's top-level names byte-match the case-preserving Doris scan slots BE keys by; the field id
        // stays the rename-safe iceberg field id.
        Schema mixed = new Schema(
                Types.NestedField.required(7, "ID", Types.IntegerType.get()),
                Types.NestedField.optional(9, "Name", Types.StringType.get()));
        Table table = createTable("mixed_preserve", mixed);
        Schema actual = table.schema();

        Map<String, TField> fields = topFields(dict(table, "ID", "Name"));

        // Case-preserved top-level names carry the ACTUAL iceberg field ids (resolved case-insensitively).
        Assertions.assertEquals(actual.caseInsensitiveFindField("id").fieldId(), fields.get("ID").getId());
        Assertions.assertEquals(actual.caseInsensitiveFindField("name").fieldId(), fields.get("Name").getId());
        // MUTATION: re-lowercase the top-level name (the pre-#65094 behavior) -> "ID"/"Name" absent, the
        // case-preserving Doris slot lookup misses -> red.
        Assertions.assertFalse(fields.containsKey("id"));
        Assertions.assertFalse(fields.containsKey("name"));
    }

    @Test
    public void fullSchemaFallbackPreservesMixedCaseTopLevelNamesOnly() {
        Schema schema = new Schema(
                Types.NestedField.required(7, "ID", Types.IntegerType.get()),
                Types.NestedField.optional(9, "Name", Types.StringType.get()),
                Types.NestedField.optional(11, "Payload", Types.StructType.of(
                        Types.NestedField.optional(12, "Child", Types.IntegerType.get()))));

        Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(
                schema, Collections.emptyList(), Collections.emptyMap()));

        // Snapshot-pin, Top-N lazy materialization and count-only scans have no pruned requested list and use
        // this fallback. Its top-level keys must equal the case-preserving Doris scan slots.
        Assertions.assertTrue(fields.containsKey("ID"));
        Assertions.assertTrue(fields.containsKey("Name"));
        Assertions.assertTrue(fields.containsKey("Payload"));
        Assertions.assertFalse(fields.containsKey("id"));
        Assertions.assertFalse(fields.containsKey("name"));
        Assertions.assertFalse(fields.containsKey("payload"));

        // Nested struct lookup remains lowercased by the Doris StructField contract. The top-level fix must
        // not leak into nested fields.
        Assertions.assertEquals(12, childByName(fields.get("Payload"), "child").getId());
    }

    @Test
    public void equalityDeleteCarrierPreservesMixedCaseTopLevelNames() throws Exception {
        Schema schema = new Schema(
                Types.NestedField.required(7, "ID", Types.IntegerType.get()),
                Types.NestedField.optional(9, "Name", Types.StringType.get()));
        Table table = createTable("mixed_equality", schema);

        TFileScanRangeParams params = decode(IcebergSchemaUtils.encodeEqualitySchemaEvolutionProp(
                table, schema, schema.columns(), false, false, false));
        List<TFieldPtr> fields = params.getHistorySchemaInfo().get(0).getRootField().getFields();

        Assertions.assertEquals("ID", fields.get(0).getFieldPtr().getName());
        Assertions.assertEquals("Name", fields.get(1).getFieldPtr().getName());
    }

    @Test
    public void schemaCarriersPreserveSpatialMetadata() throws Exception {
        Types.GeometryType geometry = Types.GeometryType.of("EPSG:3857");
        Types.GeographyType geography = Types.GeographyType.of("EPSG:4326", EdgeAlgorithm.KARNEY);
        Schema schema = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "geom", geometry),
                Types.NestedField.optional(3, "geog", geography),
                Types.NestedField.optional(4, "default_geom", Types.GeometryType.crs84()),
                Types.NestedField.optional(5, "default_geog",
                        Types.GeographyType.of("OGC:CRS84", EdgeAlgorithm.SPHERICAL)),
                Types.NestedField.optional(6, "payload", Types.StructType.of(
                        Types.NestedField.optional(7, "items", Types.ListType.ofOptional(8, geometry)),
                        Types.NestedField.optional(9, "props", Types.MapType.ofOptional(
                                10, 11, Types.StringType.get(), geography)))));
        Table table = createTable("spatial_carrier", SCHEMA);
        for (boolean enableVarbinary : new boolean[] {false, true}) {
            for (String encoded : Arrays.asList(
                    IcebergSchemaUtils.encodeSchemaEvolutionProp(table, schema, Collections.emptyList(),
                            false, enableVarbinary, false),
                    IcebergSchemaUtils.encodeEqualitySchemaEvolutionProp(table, schema, schema.columns(),
                            false, enableVarbinary, false))) {
                Map<String, TField> fields = topFields(decode(encoded).getHistorySchemaInfo().get(0));
                assertSpatialCarrier(fields.get("geom"), TPrimitiveType.GEOMETRY, "EPSG:3857", null);
                assertSpatialCarrier(fields.get("geog"), TPrimitiveType.GEOGRAPHY, "EPSG:4326", "karney");
                assertSpatialCarrier(fields.get("default_geom"), TPrimitiveType.GEOMETRY, "OGC:CRS84", null);
                assertSpatialCarrier(fields.get("default_geog"), TPrimitiveType.GEOGRAPHY,
                        "OGC:CRS84", "spherical");
                TField payload = fields.get("payload");
                assertSpatialCarrier(childByName(payload, "items").getNestedField()
                        .getArrayField().getItemField().getFieldPtr(),
                        TPrimitiveType.GEOMETRY, "EPSG:3857", null);
                TField props = childByName(payload, "props");
                assertSpatialCarrier(props.getNestedField().getMapField().getValueField().getFieldPtr(),
                        TPrimitiveType.GEOGRAPHY, "EPSG:4326", "karney");
                Assertions.assertEquals(TPrimitiveType.STRING, props.getNestedField().getMapField()
                        .getKeyField().getFieldPtr().getType().getType());
                Assertions.assertFalse(fields.get("id").getType().isSetSpatialCrs());
                Assertions.assertFalse(fields.get("id").getType().isSetSpatialAlgorithm());
            }
        }
    }

    private static void assertSpatialCarrier(TField field, TPrimitiveType kind, String crs, String algorithm) {
        TColumnType type = field.getType();
        Assertions.assertEquals(kind, type.getType());
        Assertions.assertTrue(type.isSetSpatialCrs());
        Assertions.assertEquals(crs, type.getSpatialCrs());
        Assertions.assertEquals(algorithm != null, type.isSetSpatialAlgorithm());
        Assertions.assertEquals(algorithm, type.getSpatialAlgorithm());
    }

    @Test
    public void keyedOffRequestedColumnsOnlyIncludesRequested() {
        // CI #969249 invariant: the -1 entry's top-level names must equal the BE scan slots BY CONSTRUCTION.
        // Keying off the requested (pruned) columns guarantees that — requesting only "name" must NOT pull in
        // "id"/"extra". MUTATION: build from table.schema() (all columns) -> the entry over-covers -> red here,
        // and (the real bug) UNDER-covers when the FE slots lead the resolved schema -> BE DCHECK on the file.
        Table table = createTable("t1", SCHEMA);
        Map<String, TField> fields = topFields(dict(table, "name"));

        Assertions.assertEquals(1, fields.size());
        Assertions.assertTrue(fields.containsKey("name"));
        Assertions.assertEquals(2, fields.get("name").getId());
    }

    // --- iceberg v3 row-lineage columns must be in the dict root (else BE ParquetReader SIGABRTs) ---

    @Test
    public void appendRowLineageAddsMetadataColumnsToDictRoot() throws Exception {
        // WHY: _row_id / _last_updated_sequence_number are GENERATED BE scan slots (they reach BE column_names)
        // but are NOT in schema.columns(), so a dict keyed off the requested columns omits them. BE's ParquetReader
        // iterates column_names and calls StructNode.children_column_exists(name) -> children.at(name), which
        // std::out_of_range-SIGABRTs the whole BE on a missing key (the exact crash on
        // "select _row_id from a v2->v3 upgraded table"). With appendRowLineage=true both columns must appear in
        // the dict root carrying their RESERVED iceberg field ids (BE matches them against the FILE field ids and
        // registers them not-in-file for a "null after upgrade" file). MUTATION: skip appendRowLineageFields ->
        // _row_id absent -> red.
        Table table = createTable("v3", SCHEMA);
        String encoded = IcebergSchemaUtils.encodeSchemaEvolutionProp(
                table, table.schema(), Arrays.asList("id", "name"), true);
        Map<String, TField> fields = topFields(decode(encoded).getHistorySchemaInfo().get(0));

        Assertions.assertTrue(fields.containsKey("_row_id"));
        Assertions.assertTrue(fields.containsKey("_last_updated_sequence_number"));
        Assertions.assertEquals(2147483540, fields.get("_row_id").getId());
        Assertions.assertEquals(2147483539, fields.get("_last_updated_sequence_number").getId());
        Assertions.assertEquals(TPrimitiveType.BIGINT, fields.get("_row_id").getType().getType());
        Assertions.assertEquals(TPrimitiveType.BIGINT,
                fields.get("_last_updated_sequence_number").getType().getType());
        // the requested data columns are still carried (row-lineage is APPENDED, not a replacement)
        Assertions.assertTrue(fields.containsKey("id"));
        Assertions.assertTrue(fields.containsKey("name"));
    }

    @Test
    public void withoutAppendRowLineageDictStaysPruned() throws Exception {
        // The format-version < 3 path (appendRowLineage=false, the 2-arg overload) must NOT inject row-lineage —
        // the pruned dict stays exactly the requested slots. MUTATION: always append -> _row_id present -> red.
        Table table = createTable("v2", SCHEMA);
        String encoded = IcebergSchemaUtils.encodeSchemaEvolutionProp(table, Arrays.asList("id", "name"));
        Map<String, TField> fields = topFields(decode(encoded).getHistorySchemaInfo().get(0));

        Assertions.assertFalse(fields.containsKey("_row_id"));
        Assertions.assertFalse(fields.containsKey("_last_updated_sequence_number"));
        Assertions.assertEquals(2, fields.size());
    }

    @Test
    public void renamePreservesFieldIdAcrossEvolution() {
        // The crux of "one entry suffices": iceberg field ids are permanent. Rename name(id=2) -> full_name; the
        // dictionary keyed off the NEW name still carries the SAME field id 2, so BE matches an old file's
        // column (written as "name", field id 2) to the renamed table column by id. MUTATION: source the id from
        // the file/name rather than the stable iceberg field id -> id changes on rename -> red.
        Table table = createTable("t1", SCHEMA);
        table.updateSchema().renameColumn("name", "full_name").commit();

        Map<String, TField> fields = topFields(dict(table, "id", "full_name"));

        Assertions.assertEquals(2, fields.get("full_name").getId());
        Assertions.assertFalse(fields.containsKey("name"));
    }

    @Test
    public void emptyRequestedFallsBackToAllColumns() {
        // A count-only scan (no projected slots) / a table with no column handles yields an empty requested list;
        // the dictionary then carries all top-level columns (lowercased) so it is still a valid superset. MUTATION:
        // return an empty root struct -> BE has no table entry -> red.
        Table table = createTable("t1", SCHEMA);
        Map<String, TField> fields = topFields(dict(table /* no requested names */));

        Assertions.assertEquals(3, fields.size());
        Assertions.assertEquals(1, fields.get("id").getId());
        Assertions.assertEquals(2, fields.get("name").getId());
        Assertions.assertEquals(3, fields.get("extra").getId());
    }

    @Test
    public void failsLoudWhenRequestedColumnAbsent() {
        // A requested column absent from the resolved schema is a genuine FE/connector inconsistency; fail loud
        // rather than silently drop it (a dropped column would make BE's StructNode DCHECK-abort the whole BE).
        Table table = createTable("t1", SCHEMA);
        Assertions.assertThrows(RuntimeException.class, () -> dict(table, "id", "does_not_exist"));
    }

    // --- #65502: each field's iceberg initial default is carried onto the dict TField ---

    @Test
    public void initialDefaultsAreCarriedOntoDictFields() {
        // #65502: BE materializes a column (notably an equality-delete KEY) that is ABSENT from an OLD data
        // file with the field's iceberg initial default instead of NULL. So buildField must carry each field's
        // initial default: scalar values as the Doris string form (timestamp normalized to DATETIMEV2 spacing),
        // binary-like values (UUID/BINARY/FIXED) as a lossless Base64 carrier flagged is_base64 (their Doris
        // STRING/CHAR type can't tell BE to decode bytes). The expected values byte-match #65502's IcebergUtils
        // test. MUTATION: not setting initial_default_value -> BE backfills NULL -> mis-applied deletes -> red.
        Schema schema = new Schema(
                Types.NestedField.optional("added_int").withId(1).ofType(Types.IntegerType.get())
                        .withInitialDefault(7).build(),
                Types.NestedField.optional("added_ts").withId(2).ofType(Types.TimestampType.withoutZone())
                        .withInitialDefault(1_704_067_200_123_456L).build(),
                Types.NestedField.optional("added_uuid").withId(3).ofType(Types.UUIDType.get())
                        .withInitialDefault(UUID.fromString("00000000-0000-0000-0000-000000000000")).build(),
                Types.NestedField.optional("added_binary").withId(4).ofType(Types.BinaryType.get())
                        .withInitialDefault(ByteBuffer.wrap(new byte[] {0, 1, 2, (byte) 0xFF})).build(),
                Types.NestedField.optional("added_fixed").withId(5).ofType(Types.FixedType.ofLength(4))
                        .withInitialDefault(ByteBuffer.wrap(new byte[] {3, 2, 1, 0})).build(),
                Types.NestedField.optional("added_bool").withId(6).ofType(Types.BooleanType.get())
                        .withInitialDefault(false).build());

        Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Arrays.asList("added_int", "added_ts", "added_uuid", "added_binary", "added_fixed",
                        "added_bool"), Collections.emptyMap()));

        // INT -> plain Doris string form, NOT flagged base64.
        Assertions.assertEquals("7", fields.get("added_int").getInitialDefaultValue());
        Assertions.assertFalse(fields.get("added_int").isSetInitialDefaultValueIsBase64());
        // TIMESTAMP without zone -> iceberg ISO "T" replaced by a space for DATETIMEV2 (matches #65502).
        Assertions.assertEquals("2024-01-01 00:00:00.123456", fields.get("added_ts").getInitialDefaultValue());
        Assertions.assertFalse(fields.get("added_ts").isSetInitialDefaultValueIsBase64());
        // UUID defaults use canonical text so native UUID deserialization preserves their logical type.
        Assertions.assertEquals("00000000-0000-0000-0000-000000000000", fields.get("added_uuid").getInitialDefaultValue());
        Assertions.assertFalse(fields.get("added_uuid").isInitialDefaultValueIsBase64());
        // BINARY / FIXED -> iceberg's identity human form is already Base64 of the raw bytes, flagged base64.
        Assertions.assertEquals("AAEC/w==", fields.get("added_binary").getInitialDefaultValue());
        Assertions.assertTrue(fields.get("added_binary").isInitialDefaultValueIsBase64());
        Assertions.assertEquals("AwIBAA==", fields.get("added_fixed").getInitialDefaultValue());
        Assertions.assertTrue(fields.get("added_fixed").isInitialDefaultValueIsBase64());
        // The mapped primitive type is part of the carrier: BE uses it to create the typed default literal.
        Assertions.assertEquals("false", fields.get("added_bool").getInitialDefaultValue());
        Assertions.assertEquals(TPrimitiveType.BOOLEAN, fields.get("added_bool").getType().getType());
    }

    @Test
    public void dictCarriesInitialDefaultRatherThanWriteDefault() {
        // Old files are read with the initial default; the write default only fills omitted columns of new rows.
        // A timestamptz default keeps its UTC offset so every session zone reads the same instant.
        Schema schema = new Schema(
                Types.NestedField.optional("added_column").withId(1).ofType(Types.IntegerType.get())
                        .withInitialDefault(7).withWriteDefault(9).build(),
                Types.NestedField.optional("added_timestamptz").withId(2).ofType(Types.TimestampType.withZone())
                        .withInitialDefault(1_704_067_200_123_456L).build());

        Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Arrays.asList("added_column", "added_timestamptz"), Collections.emptyMap()));

        Assertions.assertEquals("7", fields.get("added_column").getInitialDefaultValue());
        Assertions.assertEquals("2024-01-01 00:00:00.123456+00:00",
                fields.get("added_timestamptz").getInitialDefaultValue());
    }

    @Test
    public void complexInitialDefaultsUseIcebergJsonAndMarkBinaryLeaves() {
        Types.StructType structType = Types.StructType.of(
                Types.NestedField.optional(11, "bytes", Types.BinaryType.get()),
                Types.NestedField.optional(12, "uuid", Types.UUIDType.get()));
        GenericRecord structDefault = GenericRecord.create(structType);
        structDefault.set(0, ByteBuffer.wrap(new byte[] {0, 1, (byte) 0xff}));
        structDefault.set(1, UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"));

        Types.ListType listType = Types.ListType.ofOptional(21, Types.FixedType.ofLength(2));
        Types.MapType mapType = Types.MapType.ofOptional(
                31, 32, Types.UUIDType.get(), Types.BinaryType.get());
        Map<UUID, ByteBuffer> mapDefault = new LinkedHashMap<>();
        mapDefault.put(UUID.fromString("00112233-4455-6677-8899-aabbccddeeff"),
                ByteBuffer.wrap(new byte[] {0, (byte) 0xff}));

        Assertions.assertEquals(
                "{\"11\":\"0001FF\",\"12\":\"00112233-4455-6677-8899-aabbccddeeff\"}",
                IcebergSchemaUtils.serializeInitialDefault(structType, structDefault, false));
        Assertions.assertEquals("[\"ABCD\"]", IcebergSchemaUtils.serializeInitialDefault(
                listType, Collections.singletonList(
                        ByteBuffer.wrap(new byte[] {(byte) 0xab, (byte) 0xcd})), false));
        Assertions.assertEquals(
                "{\"keys\":[\"00112233-4455-6677-8899-aabbccddeeff\"],\"values\":[\"00FF\"]}",
                IcebergSchemaUtils.serializeInitialDefault(mapType, mapDefault, false));

        // Iceberg 1.10 rejects non-null defaults on nested fields when constructing NestedField. Build the
        // schema without parent defaults to independently verify that every binary-like leaf is tagged for
        // decoding when a complex default arrives through a compatible metadata implementation.
        Schema schema = new Schema(
                Types.NestedField.optional(10, "struct_default", structType),
                Types.NestedField.optional(20, "list_default", listType),
                Types.NestedField.optional(30, "map_default", mapType));
        Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(
                schema, Collections.emptyList(), Collections.emptyMap()));
        TField structField = fields.get("struct_default");
        Assertions.assertTrue(childByName(structField, "bytes").isInitialDefaultValueIsBase64());
        Assertions.assertFalse(childByName(structField, "uuid").isInitialDefaultValueIsBase64());

        TField listField = fields.get("list_default");
        Assertions.assertTrue(listField.getNestedField().getArrayField().getItemField()
                .getFieldPtr().isInitialDefaultValueIsBase64());

        TField mapField = fields.get("map_default");
        Assertions.assertFalse(mapField.getNestedField().getMapField().getKeyField()
                .getFieldPtr().isInitialDefaultValueIsBase64());
        Assertions.assertTrue(mapField.getNestedField().getMapField().getValueField()
                .getFieldPtr().isInitialDefaultValueIsBase64());
    }

    @Test
    public void structChildrenCarryTheirOwnInitialDefaultsAndRequiredness() {
        // BE fills a struct child that an old file lacks from the child's own entry, and rejects the file only when
        // that entry is required without a default. Each child therefore carries its own initial default and
        // Iceberg requiredness, independently of its parent and siblings.
        Schema schema = new Schema(Types.NestedField.required(1, "payload", Types.StructType.of(
                Types.NestedField.required("nested_int").withId(2).ofType(Types.IntegerType.get())
                        .withInitialDefault(17).build(),
                Types.NestedField.optional("nested_binary").withId(3).ofType(Types.BinaryType.get())
                        .withInitialDefault(ByteBuffer.wrap(new byte[] {0, 1, 2, (byte) 0xFF})).build(),
                Types.NestedField.optional(4, "nested_uuid", Types.UUIDType.get()))));

        TField payload = topFields(IcebergSchemaUtils.buildCurrentSchema(
                schema, Collections.singletonList("payload"), Collections.emptyMap())).get("payload");

        Assertions.assertFalse(payload.isIsOptional());
        Assertions.assertFalse(payload.isSetInitialDefaultValue());
        TField nestedInt = childByName(payload, "nested_int");
        Assertions.assertEquals("17", nestedInt.getInitialDefaultValue());
        Assertions.assertFalse(nestedInt.isSetInitialDefaultValueIsBase64());
        Assertions.assertFalse(nestedInt.isIsOptional());
        TField nestedBinary = childByName(payload, "nested_binary");
        Assertions.assertEquals(3, nestedBinary.getId());
        Assertions.assertEquals("AAEC/w==", nestedBinary.getInitialDefaultValue());
        Assertions.assertTrue(nestedBinary.isInitialDefaultValueIsBase64());
        Assertions.assertTrue(nestedBinary.isIsOptional());
        TField nestedUuid = childByName(payload, "nested_uuid");
        Assertions.assertFalse(nestedUuid.isSetInitialDefaultValue());
        Assertions.assertFalse(nestedUuid.isSetInitialDefaultValueIsBase64());
        Assertions.assertTrue(nestedUuid.isIsOptional());
    }

    @Test
    public void equalityCarrierAllowsDropAndReaddNamesAtEveryLevel() throws Exception {
        Types.StructType nestedDuplicateNames = Types.StructType.of(
                Types.NestedField.optional(31, "key", Types.IntegerType.get()),
                Types.NestedField.optional(32, "key", Types.IntegerType.get()));
        List<Types.NestedField> fields = Arrays.asList(
                Types.NestedField.optional(10, "same_name", Types.IntegerType.get()),
                Types.NestedField.optional(20, "same_name", Types.IntegerType.get()),
                Types.NestedField.optional(30, "payload", nestedDuplicateNames));
        Table table = createTable("carrier", SCHEMA);

        TStructField root = decode(IcebergSchemaUtils.encodeEqualitySchemaEvolutionProp(
                table, table.schema(), fields, false, false, false)).getHistorySchemaInfo().get(0).getRootField();

        Assertions.assertEquals(Arrays.asList(10, 20, 30), root.getFields().stream()
                .map(field -> field.getFieldPtr().getId()).collect(java.util.stream.Collectors.toList()));
        Assertions.assertEquals("same_name", root.getFields().get(0).getFieldPtr().getName());
        Assertions.assertEquals("same_name", root.getFields().get(1).getFieldPtr().getName());
        List<TFieldPtr> nested = root.getFields().get(2).getFieldPtr()
                .getNestedField().getStructField().getFields();
        Assertions.assertEquals(31, nested.get(0).getFieldPtr().getId());
        Assertions.assertEquals(32, nested.get(1).getFieldPtr().getId());
        Assertions.assertEquals("key", nested.get(0).getFieldPtr().getName());
        Assertions.assertEquals("key", nested.get(1).getFieldPtr().getName());
    }

    @Test
    public void timestamptzInitialDefaultKeepsUtcOffsetWithoutLegacyFlag() {
        // The offset lets BE read a missing column's default as an instant in every session zone.
        for (boolean flag : new boolean[] {false, true}) {
            Assertions.assertEquals("2025-01-18 01:02:03.654321+00:00", IcebergSchemaUtils.serializeInitialDefault(
                    Types.TimestampType.withZone(), 1_737_162_123_654_321L, flag));
        }
    }

    @Test
    public void fieldsWithoutInitialDefaultOmitTheCarrier() {
        // A field with no initial default must NOT set initial_default_value (BE then backfills NULL, the legacy
        // behaviour). MUTATION: unconditionally setting a default -> isSet true -> red.
        Table table = createTable("t1", SCHEMA);
        Map<String, TField> fields = topFields(dict(table, "id", "name"));
        Assertions.assertFalse(fields.get("id").isSetInitialDefaultValue());
        Assertions.assertFalse(fields.get("name").isSetInitialDefaultValue());
    }

    @Test
    public void writeDefaultCarriedAsDorisString() {
        // #10: parseSchema surfaces a field's iceberg WRITE default as the FE Column default (INSERT-omitted
        // fill + DESC). Non-binary scalars use the same human-string form as the read-side initial default;
        // complex/binary-like types and a missing write default surface no Column default (null).
        // MUTATION: dropping the isBinaryLike / isPrimitiveType guard -> the binary/complex asserts flip;
        // reverting parseSchema to a hardcoded null default -> DESC/INSERT lose the write default.

        Types.NestedField intField = Types.NestedField.optional("i").withId(1)
                .ofType(Types.IntegerType.get()).withWriteDefault(42).build();
        Assertions.assertEquals("42",
                IcebergSchemaUtils.writeDefaultToDorisString(intField.type(), intField.writeDefault(), false));

        Types.NestedField strField = Types.NestedField.optional("s").withId(2)
                .ofType(Types.StringType.get()).withWriteDefault("hi").build();
        Assertions.assertEquals("hi",
                IcebergSchemaUtils.writeDefaultToDorisString(strField.type(), strField.writeDefault(), false));

        Types.NestedField boolField = Types.NestedField.optional("b").withId(3)
                .ofType(Types.BooleanType.get()).withWriteDefault(true).build();
        Assertions.assertEquals("true",
                IcebergSchemaUtils.writeDefaultToDorisString(boolField.type(), boolField.writeDefault(), false));

        // DATE: iceberg stores days-from-epoch; 19723 == 2024-01-01.
        Types.NestedField dateField = Types.NestedField.optional("d").withId(4)
                .ofType(Types.DateType.get()).withWriteDefault(19723).build();
        Assertions.assertEquals("2024-01-01",
                IcebergSchemaUtils.writeDefaultToDorisString(dateField.type(), dateField.writeDefault(), false));

        // TIMESTAMP without zone: micros; iceberg ISO 'T' becomes a DATETIMEV2 space (parity with read default).
        Types.NestedField tsField = Types.NestedField.optional("ts").withId(5)
                .ofType(Types.TimestampType.withoutZone()).withWriteDefault(1_704_067_200_123_456L).build();
        Assertions.assertEquals("2024-01-01 00:00:00.123456",
                IcebergSchemaUtils.writeDefaultToDorisString(tsField.type(), tsField.writeDefault(), false));

        // TIMESTAMP with zone retains its offset even when a legacy flag is false.
        Types.NestedField tstzField = Types.NestedField.optional("tstz").withId(6)
                .ofType(Types.TimestampType.withZone()).withWriteDefault(1_704_067_200_123_456L).build();
        String tstz = IcebergSchemaUtils.writeDefaultToDorisString(
                tstzField.type(), tstzField.writeDefault(), false);
        Assertions.assertTrue(tstz.startsWith("2024-01-01 00:00:00"),
                "timestamptz wall time preserved: " + tstz);
        Assertions.assertTrue(tstz.matches(".*(Z|[+-]\\d{2}:\\d{2})$"),
                "timestamptz offset retained when tz mapping off: " + tstz);

        // Binary-like (UUID/BINARY/FIXED): not representable as a flat Doris default literal -> null (skip).
        Types.NestedField uuidField = Types.NestedField.optional("u").withId(7)
                .ofType(Types.UUIDType.get())
                .withWriteDefault(UUID.fromString("00000000-0000-0000-0000-000000000000")).build();
        Assertions.assertEquals("00000000-0000-0000-0000-000000000000",
                IcebergSchemaUtils.writeDefaultToDorisString(uuidField.type(), uuidField.writeDefault(), false));
        Types.NestedField binField = Types.NestedField.optional("bin").withId(8)
                .ofType(Types.BinaryType.get())
                .withWriteDefault(ByteBuffer.wrap(new byte[] {0, 1, 2})).build();
        Assertions.assertNull(
                IcebergSchemaUtils.writeDefaultToDorisString(binField.type(), binField.writeDefault(), false));

        // Complex type (LIST): a flat Column default can't carry it -> null (out of scope).
        Types.NestedField listField = Types.NestedField.optional("l").withId(9)
                .ofType(Types.ListType.ofOptional(10, Types.IntegerType.get())).build();
        Assertions.assertNull(
                IcebergSchemaUtils.writeDefaultToDorisString(listField.type(), listField.writeDefault(), false));

        // No write default -> no Column default.
        Types.NestedField noDefault = Types.NestedField.optional("n").withId(11)
                .ofType(Types.IntegerType.get()).build();
        Assertions.assertNull(
                IcebergSchemaUtils.writeDefaultToDorisString(noDefault.type(), noDefault.writeDefault(), false));
    }

    // --- mapped scalar types + nested struct/array/map field ids at every level ---

    @Test
    public void scalarFieldsCarryMappedDorisTypes() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "bool_col", Types.BooleanType.get()),
                Types.NestedField.optional(2, "int_col", Types.IntegerType.get()),
                Types.NestedField.optional(3, "long_col", Types.LongType.get()),
                Types.NestedField.optional(4, "decimal_col", Types.DecimalType.of(12, 2)),
                Types.NestedField.optional(5, "timestamp_col", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(6, "fixed_col", Types.FixedType.ofLength(4)));

        Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Arrays.asList("bool_col", "int_col", "long_col", "decimal_col", "timestamp_col",
                        "fixed_col"), Collections.emptyMap(), false, false, false));

        Assertions.assertEquals(TPrimitiveType.BOOLEAN, fields.get("bool_col").getType().getType());
        Assertions.assertEquals(TPrimitiveType.INT, fields.get("int_col").getType().getType());
        Assertions.assertEquals(TPrimitiveType.BIGINT, fields.get("long_col").getType().getType());
        Assertions.assertEquals(TPrimitiveType.DECIMAL64, fields.get("decimal_col").getType().getType());
        Assertions.assertEquals(12, fields.get("decimal_col").getType().getPrecision());
        Assertions.assertEquals(2, fields.get("decimal_col").getType().getScale());
        Assertions.assertEquals(TPrimitiveType.DATETIMEV2,
                fields.get("timestamp_col").getType().getType());
        Assertions.assertEquals(6, fields.get("timestamp_col").getType().getScale());
        Assertions.assertEquals(TPrimitiveType.VARBINARY, fields.get("fixed_col").getType().getType());
        Assertions.assertFalse(fields.get("fixed_col").getType().isSetLen());

        Schema mappedSchema = new Schema(
                Types.NestedField.optional(1, "timestamp_tz_col", Types.TimestampType.withZone()),
                Types.NestedField.optional(2, "binary_col", Types.BinaryType.get()));
        Map<String, TField> mappedFields = topFields(IcebergSchemaUtils.buildCurrentSchema(mappedSchema,
                Arrays.asList("timestamp_tz_col", "binary_col"), Collections.emptyMap(), false, true, true));
        Assertions.assertEquals(TPrimitiveType.TIMESTAMPTZ,
                mappedFields.get("timestamp_tz_col").getType().getType());
        Assertions.assertEquals(TPrimitiveType.VARBINARY,
                mappedFields.get("binary_col").getType().getType());
    }

    @Test
    public void unknownUsesNullCarrierAndConcreteEvolutionRebinds() {
        Schema unknown = new Schema(Types.NestedField.optional(1, "u", Types.UnknownType.get()));
        Schema concrete = new Schema(Types.NestedField.optional(1, "u", Types.LongType.get()));
        TField oldField = topFields(IcebergSchemaUtils.buildCurrentSchema(unknown,
                Collections.singletonList("u"), Collections.emptyMap())).get("u");
        TField newField = topFields(IcebergSchemaUtils.buildCurrentSchema(concrete,
                Collections.singletonList("u"), Collections.emptyMap())).get("u");
        Assertions.assertEquals(TPrimitiveType.NULL_TYPE, oldField.getType().getType());
        Assertions.assertEquals(TPrimitiveType.BIGINT, newField.getType().getType());
        Assertions.assertEquals(oldField.getId(), newField.getId());
        Assertions.assertEquals(TPrimitiveType.NULL_TYPE, oldField.getType().getType(),
                "rebinding must not mutate an already bound schema");
    }

    @Test
    public void nestedUnknownLeavesUseNullCarriersWithoutLosingFieldIds() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "s", Types.StructType.of(
                        Types.NestedField.optional(2, "u", Types.UnknownType.get()))),
                Types.NestedField.optional(3, "a", Types.ListType.ofOptional(4, Types.UnknownType.get())),
                Types.NestedField.optional(5, "m", Types.MapType.ofOptional(6, 7,
                        Types.StringType.get(), Types.UnknownType.get())));
        Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Arrays.asList("s", "a", "m"), Collections.emptyMap()));
        TField structChild = childByName(fields.get("s"), "u");
        TField arrayChild = fields.get("a").getNestedField().getArrayField().getItemField().getFieldPtr();
        TField mapChild = fields.get("m").getNestedField().getMapField().getValueField().getFieldPtr();
        Assertions.assertEquals(2, structChild.getId());
        Assertions.assertEquals(4, arrayChild.getId());
        Assertions.assertEquals(7, mapChild.getId());
        for (TField field : Arrays.asList(structChild, arrayChild, mapChild)) {
            Assertions.assertEquals(TPrimitiveType.NULL_TYPE, field.getType().getType());
            Assertions.assertTrue(field.isIsOptional());
        }
    }

    @Test
    public void droppedUnknownEqualityCarrierKeepsPhysicalTypeResolution() throws Exception {
        Schema current = new Schema(Types.NestedField.optional(1, "u", Types.UnknownType.get()));
        Table table = createTable("unknown_equality_carrier", current,
                Collections.singletonMap("format-version", "3"));
        List<Types.NestedField> fields = Arrays.asList(current.columns().get(0),
                Types.NestedField.optional(2, "dropped_u", Types.UnknownType.get()));
        TSchema schema = decode(IcebergSchemaUtils.encodeEqualitySchemaEvolutionProp(
                table, current, fields, false, false, false)).getHistorySchemaInfo().get(0);
        Assertions.assertEquals(TPrimitiveType.NULL_TYPE, topFields(schema).get("u").getType().getType());
        Assertions.assertEquals(TPrimitiveType.STRING, topFields(schema).get("dropped_u").getType().getType());
    }

    @Test
    public void unknownWriteGuardVisitsNestedLeavesAndCreateRejectsUnknown() {
        for (org.apache.iceberg.types.Type type : Arrays.asList(
                Types.UnknownType.get(),
                Types.StructType.of(Types.NestedField.optional(2, "u", Types.UnknownType.get())),
                Types.ListType.ofOptional(3, Types.UnknownType.get()),
                Types.MapType.ofOptional(4, 5, Types.StringType.get(), Types.UnknownType.get()))) {
            Schema schema = new Schema(Types.NestedField.optional(1, "payload", type));
            Assertions.assertThrows(org.apache.doris.connector.spi.DorisConnectorException.class,
                    () -> IcebergSchemaUtils.validateNoUnknownForWrite(schema));
        }
        Assertions.assertDoesNotThrow(() -> IcebergSchemaUtils.validateNoUnknownForWrite(
                new Schema(Types.NestedField.optional(1, "id", Types.IntegerType.get()))));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergTypeMapping.toIcebergPrimitive(
                        org.apache.doris.connector.spi.ConnectorType.of("UNKNOWN")));
    }

    @Test
    public void unsupportedPrimitiveKeepsSafeScalarCarrier() {
        Schema schema = new Schema(
                Types.NestedField.optional(1, "time_col", Types.TimeType.get()));

        TField field = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Collections.singletonList("time_col"), Collections.emptyMap())).get("time_col");

        // Doris exposes Iceberg TIME as UNSUPPORTED at the catalog boundary, but BE cannot instantiate
        // TPrimitiveType.UNSUPPORTED. STRING is the inert scalar discriminator used for unsupported leaves.
        Assertions.assertEquals(TPrimitiveType.STRING, field.getType().getType());
    }

    @Test
    public void nestedTypesCarryFieldIdsAtEveryLevel() {
        // Faithful to legacy ExternalUtil (NOT paimon, which omits ids on collection elements): every nested
        // field — struct child, array element, map key/value — carries its own iceberg field id, because the
        // iceberg BE reader field-id-matches nested fields too. MUTATION: drop the element/key/value ids -> red.
        Schema nested = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "info", Types.StructType.of(
                        Types.NestedField.required(3, "a", Types.IntegerType.get()),
                        Types.NestedField.optional(4, "b", Types.StringType.get()))),
                Types.NestedField.optional(5, "tags",
                        Types.ListType.ofRequired(6, Types.StringType.get())),
                Types.NestedField.optional(7, "props",
                        Types.MapType.ofOptional(8, 9, Types.StringType.get(), Types.IntegerType.get())));
        Table table = createTable("nested", nested);
        // iceberg reassigns field ids on table creation, so read the expected ids back from the table schema.
        Schema actual = table.schema();
        Types.StructType infoType = (Types.StructType) actual.findField("info").type();
        Types.ListType tagsType = (Types.ListType) actual.findField("tags").type();
        Types.MapType propsType = (Types.MapType) actual.findField("props").type();

        Map<String, TField> fields = topFields(dict(table, "info", "tags", "props"));

        // struct
        TField info = fields.get("info");
        Assertions.assertEquals(actual.findField("info").fieldId(), info.getId());
        Assertions.assertEquals(TPrimitiveType.STRUCT, info.getType().getType());
        Assertions.assertEquals(infoType.field("a").fieldId(), childByName(info, "a").getId());
        Assertions.assertEquals(infoType.field("b").fieldId(), childByName(info, "b").getId());
        Assertions.assertEquals(TPrimitiveType.INT, childByName(info, "a").getType().getType());

        // array element
        TField tags = fields.get("tags");
        Assertions.assertEquals(TPrimitiveType.ARRAY, tags.getType().getType());
        TField element = tags.getNestedField().getArrayField().getItemField().getFieldPtr();
        Assertions.assertEquals(tagsType.elementId(), element.getId());
        Assertions.assertEquals(TPrimitiveType.STRING, element.getType().getType());

        // map key + value
        TField props = fields.get("props");
        Assertions.assertEquals(TPrimitiveType.MAP, props.getType().getType());
        Assertions.assertEquals(propsType.keyId(),
                props.getNestedField().getMapField().getKeyField().getFieldPtr().getId());
        Assertions.assertEquals(propsType.valueId(),
                props.getNestedField().getMapField().getValueField().getFieldPtr().getId());
    }

    @Test
    public void timestamptzFieldsCarryInstantMarkerAtEveryLevel() {
        // Spark and Hive write timestamptz as INT96 without an instant annotation, so BE reads it as an instant only
        // when the field says so. timestamp and timestamp_ns stay unmarked whatever the catalog mapping flag is.
        // MUTATION: drop the marker -> red; also mark timestamp fields -> red.
        Schema schema = new Schema(
                Types.NestedField.optional(1, "tz", Types.TimestampType.withZone()),
                Types.NestedField.optional(2, "wall", Types.TimestampType.withoutZone()),
                Types.NestedField.optional(3, "wall_ns", Types.TimestampNanoType.withoutZone()),
                Types.NestedField.optional(4, "info", Types.StructType.of(
                        Types.NestedField.optional(5, "tz", Types.TimestampType.withZone()),
                        Types.NestedField.optional(6, "wall", Types.TimestampType.withoutZone()))),
                Types.NestedField.optional(7, "tzs",
                        Types.ListType.ofOptional(8, Types.TimestampType.withZone())),
                Types.NestedField.optional(9, "by_tz", Types.MapType.ofOptional(10, 11,
                        Types.TimestampType.withZone(), Types.TimestampType.withoutZone())));

        for (boolean enableTimestampTz : new boolean[] {false, true}) {
            Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                    Arrays.asList("tz", "wall", "wall_ns", "info", "tzs", "by_tz"), Collections.emptyMap(),
                    false, false, enableTimestampTz));

            assertInstantMarker(fields.get("tz"));
            Assertions.assertFalse(fields.get("wall").isSetTimestampIsAdjustedToUtc());
            Assertions.assertFalse(fields.get("wall_ns").isSetTimestampIsAdjustedToUtc());
            TField info = fields.get("info");
            Assertions.assertFalse(info.isSetTimestampIsAdjustedToUtc());
            assertInstantMarker(childByName(info, "tz"));
            Assertions.assertFalse(childByName(info, "wall").isSetTimestampIsAdjustedToUtc());
            assertInstantMarker(fields.get("tzs").getNestedField().getArrayField().getItemField().getFieldPtr());
            TField byTz = fields.get("by_tz");
            assertInstantMarker(byTz.getNestedField().getMapField().getKeyField().getFieldPtr());
            Assertions.assertFalse(byTz.getNestedField().getMapField().getValueField().getFieldPtr()
                    .isSetTimestampIsAdjustedToUtc());
        }
    }

    private static void assertInstantMarker(TField field) {
        Assertions.assertTrue(field.isSetTimestampIsAdjustedToUtc(), field.getName());
        Assertions.assertTrue(field.isTimestampIsAdjustedToUtc(), field.getName());
    }

    @Test
    public void nestedStructChildNamesAreLowercased() {
        // The crash repro (test_iceberg_struct_schema_evolution / DROP_AND_ADD): a struct child whose iceberg
        // name has mixed case must be emitted LOWERCASED. The Doris slot's DataTypeStruct child names are
        // force-lowercased (StructField ctor -> this.name = name.toLowerCase()), and BE's StructNode looks the
        // child up by that lowercase name (children_column_exists/children.at). Keeping the iceberg case
        // ("DROP_AND_ADD") makes BE's children.at("drop_and_add") throw std::out_of_range -> SIGABRT on the whole
        // struct read (the DCHECK guard is compiled out in a Release BE). MUTATION (the bug): emit field.name()
        // verbatim for struct children -> the lowercase key is absent / the iceberg-cased key leaks -> red.
        Schema mixed = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "a_struct", Types.StructType.of(
                        Types.NestedField.optional(3, "keep", Types.LongType.get()),
                        Types.NestedField.optional(4, "DROP_AND_ADD", Types.LongType.get()))));
        Table table = createTable("mixed_nested", mixed);
        // iceberg reassigns field ids on create, so read the expected id back from the table schema.
        Types.StructType structType = (Types.StructType) table.schema().findField("a_struct").type();

        TField aStruct = topFields(dict(table, "a_struct")).get("a_struct");
        Assertions.assertEquals(Collections.singletonList("keep"),
                aStruct.getNestedField().getStructField().getFields().get(0).getFieldPtr().getNameMapping());
        TField mixedChild = aStruct.getNestedField().getStructField().getFields().get(1).getFieldPtr();
        Assertions.assertEquals(Collections.singletonList("DROP_AND_ADD"), mixedChild.getNameMapping());
        Assertions.assertFalse(mixedChild.isSetNameMappingIsAuthoritative());
        Map<String, Integer> childIds = new LinkedHashMap<>();
        for (TFieldPtr ptr : aStruct.getNestedField().getStructField().getFields()) {
            childIds.put(ptr.getFieldPtr().getName(), ptr.getFieldPtr().getId());
        }

        // the mixed-case child must be addressable by its LOWERCASE name (the BE StructNode lookup key) and still
        // carry its (rename-safe) iceberg field id ...
        Assertions.assertTrue(childIds.containsKey("drop_and_add"));
        Assertions.assertEquals(structType.field("DROP_AND_ADD").fieldId(),
                childIds.get("drop_and_add").intValue());
        // ... and the iceberg-cased name must NOT leak through (that is exactly what aborts BE).
        Assertions.assertFalse(childIds.containsKey("DROP_AND_ADD"));
        Assertions.assertTrue(childIds.containsKey("keep"));
    }

    // --- name mapping (BE's fallback for old files lacking embedded field ids) ---

    @Test
    public void nameMappingCarriedWhenTablePropertyPresent() {
        // A table with schema.name-mapping.default makes each field carry TField.nameMapping so BE's
        // by_parquet_field_id_with_name_mapping can resolve old files written before field ids were embedded.
        // MUTATION: skip setting nameMapping -> isSetNameMapping false -> red.
        String json = NameMappingParser.toJson(MappingUtil.create(SCHEMA));
        Table table = createTable("t1", SCHEMA,
                Collections.singletonMap(TableProperties.DEFAULT_NAME_MAPPING, json));

        Map<String, TField> fields = topFields(dict(table, "id", "name"));

        Assertions.assertTrue(fields.get("id").isSetNameMapping());
        Assertions.assertEquals(Collections.singletonList("id"), fields.get("id").getNameMapping());
        Assertions.assertTrue(fields.get("name").isSetNameMapping());
        Assertions.assertEquals(Collections.singletonList("name"), fields.get("name").getNameMapping());
        // #65784: a present table-level mapping is AUTHORITATIVE for every field. MUTATION: drop the flag -> red.
        Assertions.assertTrue(fields.get("id").isNameMappingIsAuthoritative());
        Assertions.assertTrue(fields.get("name").isNameMappingIsAuthoritative());
    }

    @Test
    public void noNameMappingWhenTablePropertyAbsent() {
        // Without the property, no field carries a name mapping (BE then uses embedded field ids only). MUTATION:
        // unconditionally set nameMapping -> isSetNameMapping true -> red.
        Table table = createTable("t1", SCHEMA);
        Map<String, TField> fields = topFields(dict(table, "id", "name"));
        Assertions.assertFalse(fields.get("id").isSetNameMapping());
        Assertions.assertFalse(fields.get("name").isSetNameMapping());
        // #65784: no property -> the authoritative flag stays unset, so BE keeps the legacy name fallback (an
        // old-FE plan's behavior on a new BE). MUTATION: unconditionally set the flag -> red.
        Assertions.assertFalse(fields.get("id").isSetNameMappingIsAuthoritative());
        Assertions.assertFalse(fields.get("name").isSetNameMappingIsAuthoritative());
    }

    @Test
    public void partialNameMappingPreservedAsAuthoritativeEmptyList() {
        // #65784 CORE FIX. With a PARTIAL table-level mapping (only field 1 "a" is named; field 2 "b" is
        // deliberately absent), the unmapped field "b" must still carry an EXPLICIT EMPTY mapping + the
        // authoritative flag — so BE materializes it as its default/NULL for a legacy file lacking field ids,
        // instead of silently matching a physical column named "b" and reading unrelated data. Exercised at the
        // builder with a hand-built partial map to isolate the fix from iceberg createTable id-reassignment (the
        // property->extractNameMapping->dict flow is covered by nameMappingCarriedWhenTablePropertyPresent).
        // MUTATION: re-gate on nameMapping.containsKey(fieldId) -> "b" carries no mapping -> red.
        Schema schema = new Schema(
                Types.NestedField.required(1, "a", Types.IntegerType.get()),
                Types.NestedField.required(2, "b", Types.IntegerType.get()));
        Map<Integer, List<String>> partial = Collections.singletonMap(1, Collections.singletonList("a"));

        // hasNameMapping=true: the table carries a (partial) mapping, so it is authoritative for EVERY field.
        Map<String, TField> fields = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Arrays.asList("a", "b"), partial, true, false));

        // mapped field -> its alias, authoritative
        Assertions.assertTrue(fields.get("a").isSetNameMapping());
        Assertions.assertEquals(Collections.singletonList("a"), fields.get("a").getNameMapping());
        Assertions.assertTrue(fields.get("a").isNameMappingIsAuthoritative());
        // unmapped field -> EMPTY list SET (NOT omitted), authoritative
        Assertions.assertTrue(fields.get("b").isSetNameMapping());
        Assertions.assertTrue(fields.get("b").getNameMapping().isEmpty());
        Assertions.assertTrue(fields.get("b").isNameMappingIsAuthoritative());
    }

    @Test
    public void hasNameMappingDistinguishesAbsentFromPresentEmpty() {
        // #65784 distinction (mirrors ExternalUtilTest.testInitSchemaInfoForAllColumnDistinguishesAbsentAndEmpty
        // NameMapping): hasNameMapping=true with an EMPTY map (a table mapping that is PRESENT but maps nothing)
        // is still authoritative — every field gets an empty list + the flag; hasNameMapping=false (property
        // absent) sets NEITHER. Exercised at the builder to isolate the flag from iceberg JSON parsing.
        Schema schema = new Schema(Types.NestedField.required(1, "a", Types.IntegerType.get()));

        Map<String, TField> present = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Collections.singletonList("a"), Collections.emptyMap(), true, false));
        Assertions.assertTrue(present.get("a").isSetNameMapping());
        Assertions.assertTrue(present.get("a").getNameMapping().isEmpty());
        Assertions.assertTrue(present.get("a").isNameMappingIsAuthoritative());

        Map<String, TField> absent = topFields(IcebergSchemaUtils.buildCurrentSchema(schema,
                Collections.singletonList("a"), Collections.emptyMap(), false, false));
        Assertions.assertFalse(absent.get("a").isSetNameMapping());
        Assertions.assertFalse(absent.get("a").isSetNameMappingIsAuthoritative());
    }

    @Test
    public void extractNameMappingRecursesIntoNestedFields() {
        // extractNameMapping must capture NESTED field ids too (legacy extractMappingsFromNameMapping recurses),
        // so an old file's nested column can also fall back to name matching. MUTATION: stop recursing into
        // nestedMapping -> the nested ids are absent -> red.
        Schema nested = new Schema(
                Types.NestedField.required(1, "id", Types.IntegerType.get()),
                Types.NestedField.optional(2, "info", Types.StructType.of(
                        Types.NestedField.required(3, "a", Types.IntegerType.get()))));
        String json = NameMappingParser.toJson(MappingUtil.create(nested));
        Table table = createTable("nested", nested,
                Collections.singletonMap(TableProperties.DEFAULT_NAME_MAPPING, json));

        Map<Integer, List<String>> mapping = IcebergSchemaUtils.extractNameMapping(table).orElseThrow();

        Assertions.assertEquals(Collections.singletonList("id"), mapping.get(1));
        Assertions.assertEquals(Collections.singletonList("info"), mapping.get(2));
        Assertions.assertEquals(Collections.singletonList("a"), mapping.get(3));
    }

    @Test
    public void malformedNameMappingFailsInsteadOfFallingBackToCurrentNames() {
        // Iceberg refuses to read a table whose name mapping cannot be parsed (Spark's BaseReader parses the
        // property while constructing the file reader), so the connector must surface the metadata fault.
        // Rewriting the property into current-schema aliases would silently return NULL for the renamed
        // columns of ID-less files instead of reporting it.
        Table table = createTable("t1", SCHEMA,
                Collections.singletonMap(TableProperties.DEFAULT_NAME_MAPPING, "{not valid json"));

        DorisConnectorException exception = Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergSchemaUtils.extractNameMapping(table));
        Assertions.assertTrue(exception.getMessage().contains(TableProperties.DEFAULT_NAME_MAPPING));
        Assertions.assertTrue(exception.getMessage().contains("t1"));
    }

    @Test
    public void validEmptyNameMappingStaysAuthoritative() {
        // An explicitly empty mapping is NOT the same as an absent property: it stays authoritative, so an
        // ID-less file's columns resolve to their defaults/NULLs instead of matching by current name.
        Table table = createTable("t1", SCHEMA,
                Collections.singletonMap(TableProperties.DEFAULT_NAME_MAPPING, "[]"));

        Map<Integer, List<String>> mapping = IcebergSchemaUtils.extractNameMapping(table).orElseThrow();
        Assertions.assertTrue(mapping.isEmpty());

        Map<String, TField> fields = topFields(dict(table, "id", "name"));
        Assertions.assertTrue(fields.get("id").isNameMappingIsAuthoritative());
        Assertions.assertTrue(fields.get("id").getNameMapping().isEmpty());
    }

    // --- round-trip through the prop transport (what the generic node does) ---

    @Test
    public void applyRoundTripsThroughEncodedProp() {
        // getScanNodeProperties encodes the dict, populateScanLevelParams applies it to the real params — the
        // exact path the generic PluginDrivenScanNode round-trips. MUTATION: drop one of the two copied fields in
        // applySchemaEvolution -> the params are missing it -> red.
        Table table = createTable("t1", SCHEMA);
        String encoded = IcebergSchemaUtils.encodeSchemaEvolutionProp(table, Arrays.asList("id", "name"));

        TFileScanRangeParams params = new TFileScanRangeParams();
        IcebergSchemaUtils.applySchemaEvolution(params, encoded);

        Assertions.assertEquals(-1L, params.getCurrentSchemaId());
        Assertions.assertEquals(1, params.getHistorySchemaInfoSize());
        TStructField root = params.getHistorySchemaInfo().get(0).getRootField();
        Assertions.assertEquals(2, root.getFieldsSize());
    }

    @Test
    public void applyIsNoOpForNullOrEmpty() {
        // A null/empty prop (e.g. another connector's props map) must leave the params untouched, not throw.
        TFileScanRangeParams params = new TFileScanRangeParams();
        IcebergSchemaUtils.applySchemaEvolution(params, null);
        IcebergSchemaUtils.applySchemaEvolution(params, "");
        Assertions.assertFalse(params.isSetCurrentSchemaId());
        Assertions.assertFalse(params.isSetHistorySchemaInfo());
    }

    @Test
    public void applyFailsLoudOnCorruptProp() {
        // The prop is produced by us, so a decode failure is a real bug — fail loud rather than silently drop it
        // (a dropped dict re-introduces the silent wrong-rows BLOCKER on schema-evolved native reads).
        TFileScanRangeParams params = new TFileScanRangeParams();
        Assertions.assertThrows(RuntimeException.class,
                () -> IcebergSchemaUtils.applySchemaEvolution(params, "!!!not-base64-thrift!!!"));
    }

    @Test
    public void variantInitialDefaultMustBeNull() {
        // A VARIANT added without an initial-default reads as NULL from older data files, and any other
        // initial-default is rejected rather than handed to BE.
        Assertions.assertNull(IcebergSchemaUtils.writeDefaultToDorisString(Types.VariantType.get(), null, false));
        DorisConnectorException exception = Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergSchemaUtils.serializeInitialDefault(Types.VariantType.get(), "non-null-variant", false));
        Assertions.assertEquals("Iceberg VARIANT initial-default must be NULL", exception.getMessage());
    }
}
