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

package org.apache.doris.cdcclient.source.deserialize;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.data.Envelope;

import org.apache.doris.cdcclient.common.Constants;
import org.apache.kafka.connect.data.Decimal;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Unit tests for the full {@link DebeziumJsonDeserializer#deserialize} path: operation handling
 * (create/update/delete), the {@code __DORIS_DELETE_SIGN} marker, column exclusion, and the
 * non-data-change short-circuit. Records are built from an in-memory Debezium envelope, so no
 * database is required.
 */
class DebeziumJsonDeserializeRecordTest {

    private static final String DELETE_SIGN = Constants.DORIS_DELETE_SIGN;
    private static final ObjectMapper MAPPER =
            new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private final Schema rowSchema =
            SchemaBuilder.struct()
                    .name("t1.Value")
                    .field("id", Schema.INT32_SCHEMA)
                    .field("name", Schema.OPTIONAL_STRING_SCHEMA)
                    .field("amount", Decimal.builder(2).optional().build())
                    .build();

    private final Schema sourceSchema =
            SchemaBuilder.struct().name("source").field("table", Schema.STRING_SCHEMA).build();

    private final Envelope envelope =
            Envelope.defineSchema()
                    .withName("t1.Envelope")
                    .withRecord(rowSchema)
                    .withSource(sourceSchema)
                    .build();

    @Test
    void create_emitsAfterRowWithDeleteSignZero() throws Exception {
        DebeziumJsonDeserializer deserializer = newDeserializer(new HashMap<>());
        SourceRecord record =
                record(envelopeValue(Envelope.Operation.CREATE, null, row(1, "alice", "12.34")));

        DeserializeResult result = deserializer.deserialize(new HashMap<>(), record);

        assertEquals(DeserializeResult.Type.DML, result.getType());
        assertEquals(1, result.getRecords().size());
        JsonNode row = MAPPER.readTree(result.getRecords().get(0));
        assertEquals(1, row.get("id").asInt());
        assertEquals("alice", row.get("name").asText());
        assertEquals(0, new BigDecimal("12.34").compareTo(row.get("amount").decimalValue()));
        assertEquals(0, row.get(DELETE_SIGN).asInt());
    }

    @Test
    void update_emitsAfterRowWithDeleteSignZero() throws Exception {
        DebeziumJsonDeserializer deserializer = newDeserializer(new HashMap<>());
        SourceRecord record =
                record(
                        envelopeValue(
                                Envelope.Operation.UPDATE,
                                row(1, "old", "1.00"),
                                row(1, "new", "2.00")));

        DeserializeResult result = deserializer.deserialize(new HashMap<>(), record);

        JsonNode row = MAPPER.readTree(result.getRecords().get(0));
        assertEquals("new", row.get("name").asText());
        assertEquals(0, row.get(DELETE_SIGN).asInt());
    }

    @Test
    void delete_emitsBeforeRowWithDeleteSignOne() throws Exception {
        DebeziumJsonDeserializer deserializer = newDeserializer(new HashMap<>());
        SourceRecord record =
                record(envelopeValue(Envelope.Operation.DELETE, row(7, "bob", "9.99"), null));

        DeserializeResult result = deserializer.deserialize(new HashMap<>(), record);

        assertEquals(1, result.getRecords().size());
        JsonNode row = MAPPER.readTree(result.getRecords().get(0));
        assertEquals(7, row.get("id").asInt());
        assertEquals(1, row.get(DELETE_SIGN).asInt());
    }

    @Test
    void excludeColumns_dropsConfiguredColumn() throws Exception {
        Map<String, String> config = new HashMap<>();
        config.put("table.t1.exclude_columns", "name");
        DebeziumJsonDeserializer deserializer = newDeserializer(config);

        SourceRecord record =
                record(envelopeValue(Envelope.Operation.CREATE, null, row(1, "alice", "12.34")));
        DeserializeResult result = deserializer.deserialize(new HashMap<>(), record);

        JsonNode row = MAPPER.readTree(result.getRecords().get(0));
        assertFalse(row.has("name"));
        assertTrue(row.has("id"));
    }

    @Test
    void floatVector_emitsNumericArray() throws Exception {
        Schema vector =
                SchemaBuilder.array(Schema.FLOAT32_SCHEMA)
                        .name("io.debezium.data.FloatVector")
                        .version(1)
                        .optional()
                        .build();
        Schema vectorRow =
                SchemaBuilder.struct()
                        .name("vector.Value")
                        .field("id", Schema.INT32_SCHEMA)
                        .field("v1", vector)
                        .field("tail", Schema.OPTIONAL_STRING_SCHEMA)
                        .build();
        Struct after =
                new Struct(vectorRow)
                        .put("id", 1)
                        .put("v1", java.util.Arrays.asList(1.25f, -2.5f, 0f, 4f))
                        .put("tail", "tail");
        for (Envelope.Operation operation : List.of(Envelope.Operation.CREATE, Envelope.Operation.READ)) {
            JsonNode row = deserializeRow(operation, after);
            assertTrue(row.get("v1").isArray());
            assertEquals(MAPPER.readTree("[1.25,-2.5,0.0,4.0]"), row.get("v1"));
            assertEquals("tail", row.get("tail").asText());
        }
    }

    @Test
    void postgresSnapshotRetainsUuidJsonAndDecimalPrecision() throws Exception {
        Schema postgresRow =
                SchemaBuilder.struct()
                        .name("postgres_cdc_source.contract.t.Value")
                        .field("id", Schema.INT32_SCHEMA)
                        .field("pk2", Schema.INT32_SCHEMA)
                        .field(
                                "u",
                                SchemaBuilder.string()
                                        .name("io.debezium.data.Uuid")
                                        .version(1)
                                        .optional()
                                        .build())
                        .field(
                                "j",
                                SchemaBuilder.string()
                                        .name("io.debezium.data.Json")
                                        .version(1)
                                        .optional()
                                        .build())
                        .field("n", decimalSchema(38))
                        .field("hi", decimalSchema(65))
                        .field("ts", io.debezium.time.MicroTimestamp.builder().optional().build())
                        .field("t0", io.debezium.time.Timestamp.builder().optional().build())
                        .field("t3", io.debezium.time.Timestamp.builder().optional().build())
                        .field("t6", io.debezium.time.MicroTimestamp.builder().optional().build())
                        .optional()
                        .build();
        Struct after =
                new Struct(postgresRow)
                        .put("id", 1)
                        .put("pk2", 2)
                        .put("u", "123e4567-e89b-12d3-a456-426614174000")
                        .put("j", "{\"a\":[1,null],\"n\":9007199254740993}")
                        .put("n", new BigDecimal("12345678901234567890123456789012.123456"))
                        .put(
                                "hi",
                                new BigDecimal(
                                        "12345678901234567890123456789012345678901234567890123456789.123456"))
                        .put("ts", 1_796_042_096_123_456L)
                        .put("t0", 1_796_042_096_000L)
                        .put("t3", 1_796_042_096_123L)
                        .put("t6", 1_796_042_096_123_456L);

        JsonNode row = deserializeRow(Envelope.Operation.READ, after);
        assertEquals("123e4567-e89b-12d3-a456-426614174000", row.get("u").asText());
        assertEquals("12345678901234567890123456789012.123456", row.get("n").asText());
        assertEquals(
                "12345678901234567890123456789012345678901234567890123456789.123456",
                row.get("hi").asText());
        assertEquals("9007199254740993", MAPPER.readTree(row.get("j").asText()).get("n").asText());
        assertEquals("2026-11-30 12:34:56.123456", row.get("t6").asText());
    }

    @Test
    void decimalsEmitPlainJsonWithoutChangingFractionalScale() throws Exception {
        Schema decimal = Decimal.builder(-2).optional().build();
        Schema small = Decimal.builder(10).optional().build();
        Schema decimalRow = SchemaBuilder.struct()
                .name("numeric_boundary.Value")
                .field("amount", decimal)
                .field("fraction", Decimal.builder(4).build())
                .field("small", small)
                .field("small_values", SchemaBuilder.array(small).build())
                .field("values", SchemaBuilder.array(decimal).build())
                .optional()
                .build();
        Struct after = new Struct(decimalRow)
                .put("amount", new BigDecimal("1.24E+4"))
                .put("fraction", new BigDecimal("12.3450"))
                .put("small", new BigDecimal("1E-10"))
                .put("small_values", java.util.Arrays.asList(new BigDecimal("-1E-10"), null))
                .put("values", java.util.Arrays.asList(
                        new BigDecimal("1.24E+4"), new BigDecimal("-1.24E+4"),
                        new BigDecimal("0E+2"), null));

        for (Envelope.Operation operation : List.of(Envelope.Operation.READ, Envelope.Operation.CREATE)) {
            String json = deserializeJson(operation, after);
            assertEquals("12400", MAPPER.readTree(json).get("amount").asText());
            assertTrue(json.contains("\"fraction\":12.3450"), json);
            assertTrue(json.contains("\"small\":0.0000000001"), json);
            assertTrue(json.contains("\"small_values\":[-0.0000000001,null]"), json);
            assertTrue(json.contains("\"values\":[12400,-12400,0,null]"), json);
        }
    }

    @Test
    void mysqlMaximumDecimalsRemainExact() throws Exception {
        String[] columns = {"d37", "d38", "d65", "u37", "u38", "u65"};
        SchemaBuilder builder = SchemaBuilder.struct().name("mysql_boundary.Value");
        for (String column : columns) {
            builder.field(column, decimalSchema(Integer.parseInt(column.substring(1))));
        }
        Struct after = new Struct(builder.optional().build());
        for (String column : columns) {
            int precision = Integer.parseInt(column.substring(1));
            after.put(column, new BigDecimal("9".repeat(precision - 6) + ".999999"));
        }

        JsonNode row = deserializeRow(Envelope.Operation.READ, after);
        for (String column : columns) {
            int precision = Integer.parseInt(column.substring(1));
            BigDecimal expected = new BigDecimal("9".repeat(precision - 6) + ".999999");
            assertEquals(0, expected.compareTo(row.get(column).decimalValue()), column);
        }
    }

    @Test
    void mysqlVarcharBoundaryRemainsExact() throws Exception {
        Schema varcharRow =
                SchemaBuilder.struct()
                        .name("mysql_boundary.Value")
                        .field("v45", Schema.OPTIONAL_STRING_SCHEMA)
                        .optional()
                        .build();
        Struct after = new Struct(varcharRow).put("v45", "y".repeat(21845));

        JsonNode row = deserializeRow(Envelope.Operation.READ, after);
        assertEquals("y".repeat(21845), row.get("v45").asText());
    }

    @Test
    void nonDataChangeRecord_returnsEmpty() throws Exception {
        DebeziumJsonDeserializer deserializer = newDeserializer(new HashMap<>());
        // A record whose value schema has no "op" field is not a data-change record.
        SourceRecord record = new SourceRecord(null, null, "t1", sourceSchema, source("t1"));

        DeserializeResult result = deserializer.deserialize(new HashMap<>(), record);

        assertEquals(DeserializeResult.Type.EMPTY, result.getType());
    }

    @Test
    void updateComparesAllTargetKeys() throws Exception {
        DebeziumJsonDeserializer decoder = newDeserializer(Map.of("table.t1.target_table", "dst"));
        decoder.setTargetKeyProvider(
                table -> {
                    assertEquals("dst", table);
                    return Set.of("id", "name");
                });
        Struct after = row(1, "new", "2.00");

        var moved = decoder.deserialize(Map.of(), update(row(1, null, "1.00"), after)).getRecords();
        assertEquals(2, moved.size());
        assertTrue(MAPPER.readTree(moved.get(0)).get("name").isNull());
        assertEquals(1, MAPPER.readTree(moved.get(0)).get(DELETE_SIGN).asInt());
        assertEquals(0, MAPPER.readTree(moved.get(1)).get(DELETE_SIGN).asInt());
        assertEquals(1, decoder.deserialize(Map.of(), update(row(1, "new", "1.00"), after))
                .getRecords().size());
    }

    @Test
    void excludedTargetKeyWritesOnlyAfter() throws Exception {
        DebeziumJsonDeserializer decoder = newDeserializer(Map.of("table.t1.exclude_columns", "name"));
        decoder.setTargetKeyProvider(table -> Set.of("id", "name"));
        var rows = decoder.deserialize(Map.of(), update(row(1, "B", "1.00"), row(1, "C", "1.00")))
                .getRecords();
        assertEquals(1, rows.size());
        JsonNode after = MAPPER.readTree(rows.get(0));
        assertFalse(after.has("name"));
        assertEquals(0, after.get(DELETE_SIGN).asInt());
    }

    @Test
    void updateWithoutFullSourceKeyWritesOnlyAfter() throws Exception {
        DebeziumJsonDeserializer decoder = newDeserializer(Map.of());
        Struct before = row(1, "B", "1.00");
        Struct after = row(1, "C", "1.00");

        // Another source row may already own B in Doris.
        decoder.setTargetKeyProvider(table -> Set.of("name"));
        var rows = decoder.deserialize(Map.of(), update(before, after)).getRecords();
        assertEquals(1, rows.size());
        JsonNode written = MAPPER.readTree(rows.get(0));
        assertEquals("C", written.get("name").asText());
        assertEquals(0, written.get(DELETE_SIGN).asInt());

        decoder.setTargetKeyProvider(table -> Set.of("id", "name"));
        Schema composite =
                SchemaBuilder.struct()
                        .field("id", Schema.INT32_SCHEMA)
                        .field("amount", rowSchema.field("amount").schema())
                        .build();
        Struct key = new Struct(composite).put("id", 1).put("amount", before.get("amount"));
        Struct value = envelopeValue(Envelope.Operation.UPDATE, before, after);
        SourceRecord partial =
                new SourceRecord(null, null, "t1", composite, key, envelope.schema(), value);
        assertEquals(rows, decoder.deserialize(Map.of(), partial).getRecords());
        assertEquals(rows, decoder.deserialize(Map.of(), record(value)).getRecords());
    }

    @Test
    void incompleteUpdateSkipsTargetKeyLookup() throws Exception {
        DebeziumJsonDeserializer decoder = newDeserializer(Map.of());
        decoder.setTargetKeyProvider(
                table -> {
                    throw new AssertionError("Unexpected target key lookup for " + table);
                });
        Struct row = row(1, "new", "2.00");
        var rows = decoder.deserialize(Map.of(), update(null, row)).getRecords();
        assertEquals(1, rows.size());
        assertEquals(0, MAPPER.readTree(rows.get(0)).get(DELETE_SIGN).asInt());
        assertTrue(decoder.deserialize(Map.of(), update(row, null)).getRecords().isEmpty());
    }

    @Test
    void missingCompositeKeyColumnWritesOnlyAfterEvenIfFirstColumnChanged() throws Exception {
        DebeziumJsonDeserializer decoder = newDeserializer(Map.of());
        decoder.setTargetKeyProvider(table -> new LinkedHashSet<>(List.of("name", "id", "missing")));
        var rows = decoder.deserialize(Map.of(), update(row(1, "old", "1.00"), row(1, "new", "2.00")))
                .getRecords();
        assertEquals(1, rows.size());
        JsonNode after = MAPPER.readTree(rows.get(0));
        assertEquals("new", after.get("name").asText());
        assertEquals(0, after.get(DELETE_SIGN).asInt());
    }

    private SourceRecord update(Struct before, Struct after) {
        Schema keySchema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        Struct key = new Struct(keySchema).put("id", (before != null ? before : after).get("id"));
        Struct value = envelopeValue(Envelope.Operation.UPDATE, before, after);
        return new SourceRecord(null, null, "t1", keySchema, key, envelope.schema(), value);
    }

    // ─── helpers ───────────────────────────────────────────────────────────────

    private DebeziumJsonDeserializer newDeserializer(Map<String, String> config) {
        DebeziumJsonDeserializer deserializer = new DebeziumJsonDeserializer();
        deserializer.init(config);
        return deserializer;
    }

    private SourceRecord record(Struct value) {
        return new SourceRecord(null, null, "t1", value.schema(), value);
    }

    private Schema decimalSchema(int precision) {
        return Decimal.builder(6)
                .parameter("connect.decimal.precision", Integer.toString(precision))
                .optional()
                .build();
    }

    private JsonNode deserializeRow(Envelope.Operation operation, Struct after) throws Exception {
        return MAPPER.readTree(deserializeJson(operation, after));
    }

    private String deserializeJson(Envelope.Operation operation, Struct after) throws Exception {
        Envelope rowEnvelope =
                Envelope.defineSchema()
                        .withName("t1.Envelope")
                        .withRecord(after.schema())
                        .withSource(sourceSchema)
                        .build();
        Struct value =
                new Struct(rowEnvelope.schema())
                        .put(Envelope.FieldName.OPERATION, operation.code())
                        .put(Envelope.FieldName.AFTER, after)
                        .put(Envelope.FieldName.SOURCE, source("t1"));
        DeserializeResult result =
                newDeserializer(new HashMap<>()).deserialize(Map.of(), record(value));
        assertEquals(DeserializeResult.Type.DML, result.getType());
        assertEquals(1, result.getRecords().size());
        return result.getRecords().get(0);
    }

    private Struct envelopeValue(Envelope.Operation op, Struct before, Struct after) {
        Struct value = new Struct(envelope.schema());
        value.put(Envelope.FieldName.OPERATION, op.code());
        if (before != null) {
            value.put(Envelope.FieldName.BEFORE, before);
        }
        if (after != null) {
            value.put(Envelope.FieldName.AFTER, after);
        }
        value.put(Envelope.FieldName.SOURCE, source("t1"));
        return value;
    }

    private Struct source(String table) {
        return new Struct(sourceSchema).put("table", table);
    }

    private Struct row(int id, String name, String amount) {
        return new Struct(rowSchema)
                .put("id", id)
                .put("name", name)
                .put("amount", new BigDecimal(amount));
    }
}
