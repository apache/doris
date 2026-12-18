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

import org.apache.doris.cdcclient.utils.SchemaChangeTestUtils;

import static org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.EventDispatcherImpl.HISTORY_RECORD_FIELD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.common.Constants;
import org.apache.doris.job.cdc.DataSourceConfigKeys;

import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.debezium.history.FlinkJsonTableChangeSerializer;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Types;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.TableChanges;

class MySqlSchemaChangeDeserializeTest {
    private static final TableId TABLE = new TableId("db1", null, "t1");
    private static final Map<String, String> CONTEXT = Map.of(Constants.DORIS_TARGET_DB, "doris_db");
    private static final FlinkJsonTableChangeSerializer TABLE_CHANGE_SERIALIZER =
            new FlinkJsonTableChangeSerializer();

    @ParameterizedTest
    @ValueSource(strings = {
        "VECTOR",
        "VECTOR(4)",
        "VECTOR(4) GENERATED ALWAYS AS (TO_VECTOR(info ->> '$.a1')) VIRTUAL",
        "VECTOR(4) GENERATED ALWAYS AS (TO_VECTOR(info ->> '$.a1')) STORED"
    })
    void addedVectorColumnEmitsArrayDdl(String definition) throws Exception {
        Table baseline = table("id").edit().addColumn(
                Column.editor().name("info").type("JSON").jdbcType(Types.OTHER)
                        .optional(true).create()).create();
        Column vector = Column.editor().name("v1").type("VECTOR").jdbcType(Types.OTHER)
                .length(definition.equals("VECTOR") ? 2048 : 4).optional(true).create();
        Table fresh = baseline.edit().addColumn(vector).create();
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);

        DeserializeResult result = deserializer.deserialize(CONTEXT,
                schemaChangeRecord("ALTER TABLE t1 ADD COLUMN v1 " + definition, fresh));

        assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
        assertNull(result.getUnsupportedReason());
        assertEquals(Collections.singletonList("ALTER TABLE `doris_db`.`t1` ADD COLUMN `v1` ARRAY<FLOAT>"),
                SchemaChangeTestUtils.describeChanges(result));
        assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
        // The caller applies the candidate schema only after the target DDL succeeds.
        assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
    }

    @ParameterizedTest
    @CsvSource({
        "false, TINYINT(1), TINYINT",
        "true, TINYINT(1), BOOLEAN",
        "true, TINYINT(4), TINYINT",
        "true, TINYINT(1) UNSIGNED, SMALLINT",
        "true, TINYINT(1) ZEROFILL, SMALLINT",
        "true, INT1(1), BOOLEAN"
    })
    void addedTinyIntUsesJdbcOption(boolean enabled, String definition, String expected) throws Exception {
        Table baseline = table("id");
        Table fresh = baseline.edit().addColumn(Column.editor().name("flag").type("TINYINT")
                .jdbcType(Types.TINYINT).length(1).create()).create();
        MySqlDebeziumJsonDeserializer deserializer = new MySqlDebeziumJsonDeserializer();
        deserializer.init(Map.of(DataSourceConfigKeys.DATABASE, "db1", DataSourceConfigKeys.JDBC_URL,
                "jdbc:mysql://localhost/db1?tinyInt1isBit=" + enabled));
        deserializer.setTableSchemas(Collections.singletonMap(TABLE, tableChange(baseline)));

        DeserializeResult result = deserializer.deserialize(CONTEXT,
                schemaChangeRecord("ALTER TABLE t1 ADD COLUMN flag " + definition, fresh));

        assertNull(result.getUnsupportedReason());
        assertEquals(expected, result.getSchemaChanges().get(0).getColumn().getDorisType());
    }

    @ParameterizedTest
    @CsvSource({"DATETIME,0", "TIMESTAMP,0", "DATETIME(0),0", "TIMESTAMP(0),0",
        "DATETIME(6),6", "TIMESTAMP(6),6"})
    void addedTemporalColumnPreservesExplicitOrDefaultPrecision(String definition, int precision) throws Exception {
        Table baseline = table("id");
        boolean timestamp = definition.startsWith("TIMESTAMP");
        Column column = Column.editor().name("created_at")
                .type(timestamp ? "TIMESTAMP" : "DATETIME")
                .jdbcType(timestamp ? Types.TIMESTAMP_WITH_TIMEZONE : Types.TIMESTAMP)
                .length(precision).scale(precision).optional(true).create();
        Table fresh = baseline.edit().addColumn(column).create();
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);

        DeserializeResult result = deserializer.deserialize(CONTEXT,
                schemaChangeRecord("ALTER TABLE t1 ADD COLUMN created_at " + definition, fresh));

        assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
        assertNull(result.getUnsupportedReason());
        assertEquals(Collections.singletonList(
                "ALTER TABLE `doris_db`.`t1` ADD COLUMN `created_at` DATETIME(" + precision + ")"),
                SchemaChangeTestUtils.describeChanges(result));
        assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
        assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
    }

    @Test
    void unknownAddedColumnRejectsTheEntireEventAndKeepsBaseline() throws Exception {
        Table baseline = table("id");
        Table fresh = baseline.edit().addColumn(Column.editor().name("known").type("INT")
                .jdbcType(Types.INTEGER).optional(true).create())
                .addColumn(Column.editor().name("unknown").type("GEOMETRY")
                        .jdbcType(Types.OTHER).optional(true).create()).create();
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);
        DeserializeResult result = deserializer.deserialize(CONTEXT, schemaChangeRecord(
                "ALTER TABLE t1 ADD COLUMN known INT, ADD COLUMN unknown GEOMETRY", fresh));
        assertNotNull(result.getUnsupportedReason());
        assertTrue(result.getSchemaChanges().isEmpty());
        assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
        assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
    }

    @Test
    void parserFailureRequiresConfirmationWithoutApplyingBaseline() throws Exception {
        Table baseline = table("id");
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);

        DeserializeResult result =
                deserializer.deserialize(
                        CONTEXT,
                        schemaChangeRecord(null, table("id", "city")));

        assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
        assertNotNull(result.getUnsupportedReason());
        assertTrue(result.getUnsupportedReason().contains("Cannot parse schema change"));
        assertTrue(result.getUnsupportedReason().contains("Table: db1.t1 -> doris_db.t1"));
        assertFalse(result.getUnsupportedReason().contains("Source DDL:"));
        assertTrue(result.getSchemaChanges().isEmpty());
        assertEquals(1, result.getUpdatedSchemas().size());
        assertEquals(table("id", "city"), result.getUpdatedSchemas().get(TABLE).getTable());
        assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
    }

    @Test
    void schemaChangeAddExcludedColumnSkipsDdlAndAdvancesBaseline() throws Exception {
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(table("id", "name"));
        deserializer.excludeColumnsCache = Map.of(TABLE.table(), Set.of("secret"));
        Table fresh = table("id", "name", "secret");

        DeserializeResult result =
                deserializer.deserialize(
                        CONTEXT,
                        schemaChangeRecord(
                                "ALTER TABLE t1 ADD COLUMN secret INT",
                                fresh));

        assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
        assertNull(result.getUnsupportedReason());
        assertTrue(result.getSchemaChanges().isEmpty());
        assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
    }

    @Test
    void schemaChangeDropExcludedColumnSkipsDdlAndAdvancesBaseline() throws Exception {
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(table("id", "name", "secret"));
        deserializer.excludeColumnsCache = Map.of(TABLE.table(), Set.of("secret"));
        Table fresh = table("id", "name");

        DeserializeResult result =
                deserializer.deserialize(
                        CONTEXT,
                        schemaChangeRecord(
                                "ALTER TABLE t1 DROP COLUMN secret",
                                fresh));

        assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
        assertNull(result.getUnsupportedReason());
        assertTrue(result.getSchemaChanges().isEmpty());
        assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
    }

    @Test
    void dropTableDoesNotEmitDdlOrReplaceBaselineWithEmptyTable() throws Exception {
        Table baseline = table("id", "name");
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);

        DeserializeResult result =
                deserializer.deserialize(
                        CONTEXT,
                        schemaChangeRecord("DROP TABLE t1", new TableChanges().drop(baseline)));

        assertEquals(DeserializeResult.Type.EMPTY, result.getType());
        assertNull(result.getSchemaChanges());
        assertNull(result.getUpdatedSchemas());
        assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
    }

    @Test
    void recreatedTableReturnsCandidateSchemaWithoutDdlOrApplyingBaseline() throws Exception {
        Table baseline = table("id", "old_column");
        Table fresh = table("id", "name");
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);

        DeserializeResult result =
                deserializer.deserialize(
                        CONTEXT,
                        schemaChangeRecord(
                                "CREATE TABLE t1 (id INT, name INT)", new TableChanges().create(fresh)));

        assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
        assertNull(result.getUnsupportedReason());
        assertTrue(result.getSchemaChanges().isEmpty());
        assertEquals(
                TableChanges.TableChangeType.CREATE,
                result.getUpdatedSchemas().get(TABLE).getType());
        assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
        assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
    }

    @Test
    void mixedAddColumnAndIndexEmitsOnlyColumnDdl() throws Exception {
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(table("id"));
        Table fresh = table("id", "age");

        DeserializeResult result =
                deserializer.deserialize(
                        CONTEXT,
                        schemaChangeRecord(
                                "ALTER TABLE t1 ADD COLUMN age INT, ADD INDEX idx_age (age)", fresh));

        assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
        assertNull(result.getUnsupportedReason());
        assertEquals(
                Collections.singletonList("ALTER TABLE `doris_db`.`t1` ADD COLUMN `age` INT"),
                SchemaChangeTestUtils.describeChanges(result));
        assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
    }

    @Test
    void commentOnlyModifyRequiresConfirmationUnlessIgnored() throws Exception {
        Column city = Column.editor().name("city").type("VARCHAR").jdbcType(Types.VARCHAR)
                .length(30).optional(true).comment("old comment").create();
        Table baseline = table("id").edit().addColumn(city).create();
        Table fresh = baseline.edit()
                .addColumn(baseline.columnWithName("city").edit().comment("new comment").create())
                .create();
        for (String behavior : new String[] {"evolve", "ignore"}) {
            MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);
            Map<String, String> context = new HashMap<>(CONTEXT);
            context.put(DataSourceConfigKeys.SCHEMA_CHANGE_BEHAVIOR, behavior);

            DeserializeResult result =
                    deserializer.deserialize(
                            context,
                            schemaChangeRecord(
                                    "ALTER TABLE t1 MODIFY COLUMN city VARCHAR(30) COMMENT 'new comment'",
                                    fresh));

            assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
            if ("evolve".equals(behavior)) {
                assertNotNull(result.getUnsupportedReason());
                assertTrue(result.getUnsupportedReason().contains("MODIFY COLUMN is not supported (city)"));
                assertFalse(result.getUnsupportedReason().contains("city -> city"));
            } else {
                assertNull(result.getUnsupportedReason());
            }
            assertTrue(result.getSchemaChanges().isEmpty());
            assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
            assertEquals(
                    "new comment",
                    result.getUpdatedSchemas().get(TABLE).getTable().columnWithName("city").comment());
            assertEquals(
                    "old comment",
                    deserializer.getTableSchemas().get(TABLE).getTable().columnWithName("city").comment());
        }
    }

    @Test
    void schemaChangeMixedAddAndSameNameChangeRequiresConfirmation() throws Exception {
        Table baseline = table("id", "age", "old_col");
        Table fresh = table("id", "age", "city", "note");
        for (String alter : new String[] {"MODIFY COLUMN age INT", "CHANGE COLUMN age age INT"}) {
            MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);
            deserializer.targetTableMappingsCache = Map.of("t1", "mapped_t1");
            String ddl = "ALTER TABLE t1 ADD COLUMN city INT, " + alter
                    + ", DROP COLUMN old_col, ADD COLUMN note INT;";
            DeserializeResult result =
                    deserializer.deserialize(
                            CONTEXT,
                            schemaChangeRecord(ddl, fresh));

            assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
            assertNotNull(result.getUnsupportedReason());
            String reason = result.getUnsupportedReason();
            assertTrue(reason.contains("COLUMN is not supported (age)"));
            assertFalse(reason.contains("age -> age"));
            assertTrue(reason.contains("Table: db1.t1 -> doris_db.mapped_t1"));
            assertTrue(reason.contains("columns added=[city, note]"));
            assertTrue(reason.contains("removed=[old_col]"));
            assertTrue(reason.contains("Source DDL: [" + ddl + "]"));
            assertTrue(result.getSchemaChanges().isEmpty(), "mixed DDL must not be partially applied");
            assertEquals(fresh, result.getUpdatedSchemas().get(TABLE).getTable());
            assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
        }
    }

    @Test
    void renamedColumnRetainsBothNamesAndSourceDdl() throws Exception {
        Table baseline = table("id", "age");
        Table fresh = table("id", "age2");
        for (String alter : new String[] {"CHANGE COLUMN age age2 INT", "RENAME COLUMN age TO age2"}) {
            MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);
            String ddl = "ALTER TABLE t1 " + alter;

            DeserializeResult result = deserializer.deserialize(CONTEXT, schemaChangeRecord(ddl, fresh));

            assertNotNull(result.getUnsupportedReason());
            assertTrue(result.getUnsupportedReason().contains("COLUMN is not supported (age -> age2)"));
            assertTrue(result.getUnsupportedReason().contains("Table: db1.t1 -> doris_db.t1"));
            assertTrue(result.getUnsupportedReason().contains("Source DDL: [" + ddl + "]"));
            assertTrue(result.getSchemaChanges().isEmpty());
            assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
        }
    }

    @Test
    void ignoreReturnsUpdatedSchemasWithoutDdlOrConfirmation() throws Exception {
        Table baseline = table("id", "name");
        Map<String, String> context = new HashMap<>(CONTEXT);
        context.put(DataSourceConfigKeys.SCHEMA_CHANGE_BEHAVIOR, "ignore");
        String[] ddls = {
            "ALTER TABLE t1 ADD COLUMN city INT",
            "ALTER TABLE t1 DROP COLUMN name",
            "ALTER TABLE t1 CHANGE COLUMN name renamed INT"
        };
        Table[] fresh = {table("id", "name", "city"), table("id"), table("id", "renamed")};
        for (int i = 0; i < ddls.length; i++) {
            MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);

            DeserializeResult result =
                    deserializer.deserialize(context, schemaChangeRecord(ddls[i], fresh[i]));

            assertEquals(DeserializeResult.Type.SCHEMA_CHANGE, result.getType());
            assertNull(result.getUnsupportedReason());
            assertTrue(result.getSchemaChanges().isEmpty());
            assertEquals(fresh[i], result.getUpdatedSchemas().get(TABLE).getTable());
            assertEquals(baseline, deserializer.getTableSchemas().get(TABLE).getTable());
        }
    }

    @Test
    void schemaChangeExcludedModifyDoesNotRequireConfirmation() throws Exception {
        Table baseline = table("id", "age");
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(baseline);
        deserializer.excludeColumnsCache = Map.of(TABLE.table(), Set.of("age"));

        DeserializeResult result =
                deserializer.deserialize(
                        CONTEXT, schemaChangeRecord("ALTER TABLE t1 MODIFY COLUMN age INT", baseline));

        assertNull(result.getUnsupportedReason());
        assertTrue(result.getSchemaChanges().isEmpty());
    }

    @Test
    void schemaChangeDisabledSkipsSchemaEvent() throws Exception {
        MySqlDebeziumJsonDeserializer deserializer = newDeserializer(table("id", "name"));
        Map<String, String> context = new HashMap<>(CONTEXT);
        context.put(DataSourceConfigKeys.SCHEMA_CHANGE_ENABLED, "false");

        DeserializeResult result =
                deserializer.deserialize(
                        context,
                        schemaChangeRecord(
                                "ALTER TABLE t1 ADD COLUMN city INT",
                                table("id", "name", "city")));

        assertEquals(DeserializeResult.Type.EMPTY, result.getType());
        assertTrue(result.getRecords().isEmpty());
    }

    private static MySqlDebeziumJsonDeserializer newDeserializer(Table table) {
        MySqlDebeziumJsonDeserializer deserializer = new MySqlDebeziumJsonDeserializer();
        Map<String, String> props = new HashMap<>();
        props.put(DataSourceConfigKeys.DATABASE, "db1");
        deserializer.init(props);
        deserializer.setTableSchemas(Collections.singletonMap(TABLE, tableChange(table)));
        return deserializer;
    }

    private static SourceRecord schemaChangeRecord(String ddl, Table table) throws Exception {
        return schemaChangeRecord(ddl, new TableChanges().alter(table));
    }

    private static SourceRecord schemaChangeRecord(String ddl, TableChanges tableChanges) throws Exception {
        Schema keySchema = SchemaBuilder.struct().name(RecordUtils.SCHEMA_CHANGE_EVENT_KEY_NAME).build();
        Struct key = new Struct(keySchema);
        Schema valueSchema =
                SchemaBuilder.struct()
                        .field(HISTORY_RECORD_FIELD, Schema.OPTIONAL_STRING_SCHEMA)
                        .build();
        Struct value =
                new Struct(valueSchema)
                        .put(HISTORY_RECORD_FIELD, historyRecord(ddl, tableChanges).toString());
        return new SourceRecord(
                Collections.singletonMap("server", "mysql"),
                Collections.singletonMap("pos", 1L),
                "mysql.schema-changes",
                keySchema,
                key,
                valueSchema,
                value);
    }

    private static HistoryRecord historyRecord(String ddl, TableChanges tableChanges) throws Exception {
        io.debezium.document.Document document =
                new HistoryRecord(
                                Collections.emptyMap(),
                                Collections.emptyMap(),
                                TABLE.catalog(),
                                TABLE.table(),
                                ddl,
                                null)
                        .document();
        document.setArray(HistoryRecord.Fields.TABLE_CHANGES, TABLE_CHANGE_SERIALIZER.serialize(tableChanges));
        return new HistoryRecord(document);
    }

    private static TableChanges.TableChange tableChange(Table table) {
        return new TableChanges.TableChange(TableChanges.TableChangeType.ALTER, table);
    }

    private static Table table(String... columns) {
        TableEditor editor = Table.editor().tableId(TABLE);
        for (String column : columns) {
            editor.addColumns(
                    Column.editor()
                            .name(column)
                            .type("INT")
                            .jdbcType(Types.INTEGER)
                            .optional(true)
                            .create());
        }
        return editor.create();
    }
}
