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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.util.Arrays;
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
    private static final ObjectMapper MAPPER = new ObjectMapper();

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

    @ParameterizedTest
    @EnumSource(value = Envelope.Operation.class, names = {"READ", "CREATE", "UPDATE", "DELETE"})
    void numericValues_preserveSerializedOutput(Envelope.Operation operation) throws Exception {
        BigDecimal amount = new BigDecimal("12345678901234567890.12345678901234567800");
        List<Double> numbers = Arrays.asList(Double.MIN_VALUE, Double.POSITIVE_INFINITY, null, -0.0d);
        Schema numericSchema =
                SchemaBuilder.struct()
                        .name("t1.NumericValue")
                        .field("single", Schema.FLOAT32_SCHEMA)
                        .field("double", Schema.FLOAT64_SCHEMA)
                        .field("amount", Decimal.builder(amount.scale()).build())
                        .field("numbers", SchemaBuilder.array(Schema.OPTIONAL_FLOAT64_SCHEMA).build())
                        .build();
        Struct numericRow =
                new Struct(numericSchema)
                        .put("single", Float.NaN)
                        .put("double", -0.0d)
                        .put("amount", amount)
                        .put("numbers", numbers);
        Envelope numericEnvelope =
                Envelope.defineSchema()
                        .withName("t1.NumericEnvelope")
                        .withRecord(numericSchema)
                        .withSource(sourceSchema)
                        .build();
        Struct value =
                new Struct(numericEnvelope.schema())
                        .put(Envelope.FieldName.OPERATION, operation.code())
                        .put(Envelope.FieldName.BEFORE, numericRow)
                        .put(Envelope.FieldName.AFTER, numericRow)
                        .put(Envelope.FieldName.SOURCE, source("t1"));
        SourceRecord record = new SourceRecord(null, null, "t1", numericEnvelope.schema(), value);

        DeserializeResult result = newDeserializer(Map.of()).deserialize(Map.of(), record);

        Map<String, Object> expected = new HashMap<>();
        expected.put("single", Float.NaN);
        expected.put("double", -0.0d);
        expected.put("amount", amount);
        expected.put("numbers", numbers);
        expected.put(DELETE_SIGN, operation == Envelope.Operation.DELETE ? 1 : 0);
        assertEquals(List.of(MAPPER.writeValueAsString(expected)), result.getRecords());
    }

    @Test
    void floatVector_emitsNumericArray() throws Exception {
        Schema vector =
                SchemaBuilder.array(Schema.FLOAT32_SCHEMA)
                        .name("io.debezium.data.FloatVector")
                        .optional()
                        .build();
        Schema vectorRow =
                SchemaBuilder.struct()
                        .name("vector.Value")
                        .field("id", Schema.INT32_SCHEMA)
                        .field("v1", vector)
                        .field("tail", Schema.STRING_SCHEMA)
                        .build();
        Envelope vectorEnvelope =
                Envelope.defineSchema()
                        .withName("vector.Envelope")
                        .withRecord(vectorRow)
                        .withSource(sourceSchema)
                        .build();
        Struct after =
                new Struct(vectorRow)
                        .put("id", 1)
                        .put("v1", java.util.Arrays.asList(1.25f, -2.5f, 0f, 4f))
                        .put("tail", "tail");
        Struct value =
                new Struct(vectorEnvelope.schema())
                        .put(Envelope.FieldName.OPERATION, "c")
                        .put(Envelope.FieldName.AFTER, after)
                        .put(Envelope.FieldName.SOURCE, source("t1"));
        SourceRecord record = new SourceRecord(null, null, "t1", vectorEnvelope.schema(), value);
        DeserializeResult result =
                newDeserializer(new HashMap<>()).deserialize(new HashMap<>(), record);
        JsonNode row = MAPPER.readTree(result.getRecords().get(0));
        assertTrue(row.get("v1").isArray());
        assertEquals(MAPPER.readTree("[1.25,-2.5,0.0,4.0]"), row.get("v1"));
        assertEquals("tail", row.get("tail").asText());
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
        return new SourceRecord(null, null, "t1", envelope.schema(), value);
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
