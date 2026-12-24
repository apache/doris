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

import org.apache.doris.cdcclient.common.Constants;
import org.apache.doris.cdcclient.exception.CdcClientException;
import org.apache.doris.cdcclient.utils.SchemaChangeHelper;
import org.apache.doris.cdcclient.utils.SchemaChangeOperation;
import org.apache.doris.job.cdc.request.TaskFailureRequest;

import org.apache.flink.cdc.connectors.base.utils.SourceRecordUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.connectors.postgres.source.schema.PostgresSchemaRecord;
import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import io.debezium.connector.AbstractSourceInfo;
import io.debezium.data.Envelope;
import io.debezium.relational.Column;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * PostgreSQL-specific deserializer with event-driven schema change handling.
 *
 * <p>Schema changes are detected from pgoutput Relation messages, which flink-cdc surfaces as
 * {@link PostgresSchemaRecord} when the source emits schema changes. The carried Debezium {@link
 * Table} is the full post-change schema and is diffed against the stored source schema baseline,
 * loaded from FE, to derive ADD/DROP column DDL. Regular DML records are emitted directly without
 * per-record schema comparison.
 *
 * <p>The baseline is also established by Relation events: when a table first appears (e.g. a stream
 * started directly from an offset without a snapshot), pgoutput sends its Relation before the first
 * DML, and the {@code stored == null} branch of {@link #handleSchemaChangeEvent} adopts the current
 * schema as the baseline (no DDL). No JDBC fallback is needed — a DML can only reach this
 * deserializer after Debezium has resolved its Relation (otherwise Debezium drops it as a
 * NoopMessage), and that Relation has already established the baseline.
 *
 * <p>In evolve mode, only ADD and DROP column are emitted. Unsupported changes require manual
 * RESUME and target-column verification before accepting the new baseline. In ignore mode, only the
 * source schema baseline is updated.
 *
 * <p>The emitted DDL is only applied on the from-to (at-least-once) write path; the TVF
 * (exactly-once) fetch path consumes DML only and does not execute schema-change records, so
 * automatic schema change is effective for from-to mode.
 */
public class PostgresDebeziumJsonDeserializer extends DebeziumJsonDeserializer {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG =
            LoggerFactory.getLogger(PostgresDebeziumJsonDeserializer.class);
    private static final String UNAVAILABLE_VALUE =
            RelationalDatabaseConnectorConfig.DEFAULT_UNAVAILABLE_VALUE_PLACEHOLDER;
    private static final ByteBuffer UNAVAILABLE_VALUE_BYTES =
            ByteBuffer.wrap(UNAVAILABLE_VALUE.getBytes(StandardCharsets.UTF_8));

    @Override
    public DeserializeResult deserialize(Map<String, String> context, SourceRecord record)
            throws IOException {
        // 1. Schema change event (pgoutput Relation -> PostgresSchemaRecord).
        if (SourceRecordUtils.isSchemaChangeEvent(record)) {
            if (!isSchemaChangeEnabled(context)) {
                LOG.info("[SCHEMA-CHANGE-SKIPPED] Postgres schema change is disabled.");
                return DeserializeResult.empty();
            }
            return handleSchemaChangeEvent(context, record);
        }
        // 2. Non-DML (heartbeat / watermark / etc.).
        if (!RecordUtils.isDataChangeRecord(record)) {
            return DeserializeResult.empty();
        }
        checkAfterRowComplete(record);
        return super.deserialize(context, record);
    }

    /**
     * Without REPLICA IDENTITY FULL, WAL omits TOASTed values that an UPDATE did not change and
     * Debezium substitutes a placeholder. Fail instead of overwriting the Doris value with it.
     */
    private void checkAfterRowComplete(SourceRecord record) {
        Struct value = (Struct) record.value();
        Struct after = value.getStruct(Envelope.FieldName.AFTER);
        if (after == null) {
            return;
        }
        Struct source = value.getStruct(Envelope.FieldName.SOURCE);
        String table = source.getString(AbstractSourceInfo.TABLE_NAME_KEY);
        Set<String> excludedCols = excludeColumnsCache.getOrDefault(table, Collections.emptySet());
        for (Field field : after.schema().fields()) {
            if (!excludedCols.contains(field.name())
                    && isUnavailableValue(after.getWithoutDefault(field.name()))) {
                String qualifiedTable =
                        source.getString(AbstractSourceInfo.SCHEMA_NAME_KEY) + "." + table;
                throw new CdcClientException(
                        String.format(
                                "%s PostgreSQL did not send the unchanged TOAST value of column"
                                        + " '%s' in table %s. Run ALTER TABLE %s REPLICA IDENTITY"
                                        + " FULL, then recreate the job with a new snapshot",
                                TaskFailureRequest.SOURCE_VALUE_UNAVAILABLE,
                                field.name(),
                                qualifiedTable,
                                qualifiedTable));
            }
        }
    }

    private static boolean isUnavailableValue(Object value) {
        if (value instanceof String) {
            return UNAVAILABLE_VALUE.equals(value);
        }
        if (value instanceof ByteBuffer) {
            return UNAVAILABLE_VALUE_BYTES.equals(value);
        }
        return value instanceof byte[]
                && UNAVAILABLE_VALUE_BYTES.equals(ByteBuffer.wrap((byte[]) value));
    }

    /**
     * Handle a pgoutput Relation-driven schema change: diff the post-change PG schema (carried by
     * {@link PostgresSchemaRecord}) against the stored source baseline and emit ADD/DROP column
     * DDL. When no baseline exists yet (first appearance of the table), adopt the fresh schema as
     * the baseline without emitting any DDL.
     */
    private DeserializeResult handleSchemaChangeEvent(
            Map<String, String> context, SourceRecord record) {
        Table freshTable = ((PostgresSchemaRecord) record).getTable();
        // Debezium PG TableId is (catalog=null, schema, table) — matches the tableSchemas key.
        TableId tableId = freshTable.id();
        TableChanges.TableChange stored = tableSchemas != null ? tableSchemas.get(tableId) : null;
        LOG.info(
                "[SCHEMA-CHANGE] Postgres deserializer received schema change, table={},"
                        + " baselineSchemas={}, hasStoredSchema={}",
                tableId.identifier(),
                tableSchemas == null ? 0 : tableSchemas.size(),
                stored != null && stored.getTable() != null);

        // Relation events use ALTER uniformly, including when establishing the initial baseline.
        TableChanges.TableChange freshChange =
                new TableChanges.TableChange(TableChanges.TableChangeType.ALTER, freshTable);
        Map<TableId, TableChanges.TableChange> updatedSchemas = new HashMap<>();
        updatedSchemas.put(tableId, freshChange);

        // No baseline yet: adopt the fresh schema as baseline, no DDL.
        if (stored == null || stored.getTable() == null) {
            LOG.info(
                    "[SCHEMA-CHANGE] Table {}: no baseline, adopting fresh schema as baseline (no"
                            + " DDL)",
                    tableId.identifier());
            return DeserializeResult.schemaChange(Collections.emptyList(), updatedSchemas);
        }

        // Debezium equality does not compare native type IDs.
        if (stored.getTable().equals(freshTable)
                && stored.getTable().columns().stream()
                        .allMatch(
                                column ->
                                        column.nativeType()
                                                == freshTable
                                                        .columnWithName(column.name())
                                                        .nativeType())) {
            return DeserializeResult.empty();
        }
        if (isSchemaChangeIgnored(context)) {
            LOG.info(
                    "[SCHEMA-CHANGE-IGNORED] Postgres target DDL skipped for table {}",
                    tableId.identifier());
            return DeserializeResult.schemaChange(Collections.emptyList(), updatedSchemas);
        }

        String db = context.get(Constants.DORIS_TARGET_DB);
        Set<String> excludedCols =
                excludeColumnsCache.getOrDefault(tableId.table(), Collections.emptySet());
        String unsupportedReason =
                unsupportedChangeReason(stored.getTable(), freshTable, excludedCols);
        if (unsupportedReason != null) {
            return unsupportedSchemaChange(db, updatedSchemas, unsupportedReason);
        }

        List<Column> added = new ArrayList<>();
        List<String> dropped = new ArrayList<>();
        for (Column col : freshTable.columns()) {
            if (stored.getTable().columnWithName(col.name()) == null) {
                added.add(col);
            }
        }
        for (Column col : stored.getTable().columns()) {
            if (freshTable.columnWithName(col.name()) == null) {
                dropped.add(col.name());
            }
        }

        // Relation messages cannot distinguish a rename from simultaneous ADD/DROP.
        // Detect it before filtering so renames across excluded columns cannot emit partial DDL.
        boolean hasAddedAndDropped = !added.isEmpty() && !dropped.isEmpty();
        added.removeIf(col -> excludedCols.contains(col.name()));
        dropped.removeIf(excludedCols::contains);
        if (hasAddedAndDropped && (!added.isEmpty() || !dropped.isEmpty())) {
            return unsupportedSchemaChange(
                    db,
                    updatedSchemas,
                    "Cannot distinguish a column rename from simultaneous ADD/DROP");
        }

        List<SchemaChangeOperation> schemaChanges = new ArrayList<>();
        String targetTable = resolveTargetTable(tableId.table());

        for (String colName : dropped) {
            schemaChanges.add(
                    SchemaChangeOperation.dropColumn(
                            targetTable,
                            colName,
                            SchemaChangeHelper.buildDropColumnSql(db, targetTable, colName)));
        }

        for (Column col : added) {
            String colType = SchemaChangeHelper.columnToDorisType(col);
            // Do not propagate source DEFAULT expressions or NOT NULL. PostgreSQL evaluates
            // defaults before writing new rows to WAL, so subsequent DML carries the actual value.
            // Existing Doris rows are not backfilled and must remain valid with NULL in this
            // column.
            schemaChanges.add(
                    SchemaChangeOperation.addColumn(
                            targetTable,
                            col.name(),
                            SchemaChangeHelper.buildAddColumnSql(
                                    db, targetTable, col.name(), colType)));
        }

        LOG.info(
                "Postgres schema change (event-driven) for table {}: added={}, dropped={}. DDLs:"
                        + " {}",
                tableId.identifier(),
                added.stream().map(Column::name).collect(Collectors.toList()),
                dropped,
                schemaChanges.stream()
                        .map(SchemaChangeOperation::getSql)
                        .collect(Collectors.toList()));
        return DeserializeResult.schemaChange(schemaChanges, updatedSchemas);
    }

    private DeserializeResult unsupportedSchemaChange(
            String targetDb, Map<TableId, TableChanges.TableChange> updatedSchemas, String reason) {
        return DeserializeResult.unsupportedSchemaChange(
                reason, tableSchemas, updatedSchemas, targetDb, targetTableMappingsCache, null);
    }

    private static String unsupportedChangeReason(
            Table before, Table after, Set<String> excludedColumns) {
        if (!before.primaryKeyColumnNames().equals(after.primaryKeyColumnNames())) {
            return "Primary key changes are not supported";
        }
        // Compare native IDs only; modifier detection needs consistent source metadata.
        for (Column column : before.columns()) {
            if (excludedColumns.contains(column.name())) {
                continue;
            }
            Column freshColumn = after.columnWithName(column.name());
            if (freshColumn != null && column.nativeType() != freshColumn.nativeType()) {
                return "Column '"
                        + column.name()
                        + "' changes its source type from "
                        + column.typeName()
                        + " to "
                        + freshColumn.typeName()
                        + " (OID "
                        + column.nativeType()
                        + " -> "
                        + freshColumn.nativeType()
                        + ")";
            }
        }
        return null;
    }
}
