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

package org.apache.doris.cdcclient.source.reader.mysql;

import static io.debezium.connector.mysql.MySqlStreamingChangeEventSource.VECTOR_METADATA_USES_TAG_12;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.source.reader.mysql.debezium.MySqlConvertedRowEmitter;
import org.apache.doris.cdcclient.source.reader.mysql.debezium.MySqlParallelEventProcessor.ConvertedRow;
import org.apache.doris.cdcclient.source.reader.oceanbase.OceanBaseSourceReader;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.JobBaseConfig;

import com.github.shyiko.mysql.binlog.GtidSet;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffsetKind;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.data.Envelope;
import io.debezium.data.Envelope.Operation;
import io.debezium.relational.Column;
import io.debezium.relational.StructGenerator;
import io.debezium.relational.Table;
import io.debezium.relational.TableEditor;
import io.debezium.relational.TableId;
import io.debezium.relational.TableSchema;
import io.debezium.relational.history.TableChanges;
import io.debezium.util.Clock;

public class MySqlSourceReaderTest {

    private static final String SERVER_UUID = "24bc7850-2c16-11e6-a073-0242ac110002";
    private static final String EXCLUDE_HEARTBEAT_FROM_EVENT_COUNT =
            "doris.cdc.exclude.heartbeat.from.event.count";

    @Test
    void testNormalizeSslModeMapsAllLegalValues() {
        assertEquals("disabled", MySqlSourceReader.normalizeSslModeForMysql("disable"));
        assertEquals("required", MySqlSourceReader.normalizeSslModeForMysql("require"));
        assertEquals("verify_ca", MySqlSourceReader.normalizeSslModeForMysql("verify-ca"));
    }

    @Test
    void testNormalizeSslModeRejectsNull() {
        assertThrows(
                IllegalArgumentException.class,
                () -> MySqlSourceReader.normalizeSslModeForMysql(null));
    }

    @Test
    void testNormalizeSslModeRejectsMysqlUnderscoreSpelling() {
        // FE validator rejects this, but guard reader-side too.
        assertThrows(
                IllegalArgumentException.class,
                () -> MySqlSourceReader.normalizeSslModeForMysql("verify_ca"));
    }

    @Test
    void testNormalizeSslModeRejectsVerifyFull() {
        assertThrows(
                IllegalArgumentException.class,
                () -> MySqlSourceReader.normalizeSslModeForMysql("verify-full"));
    }

    @Test
    void testNormalizeSslModeRejectsUppercase() {
        assertThrows(
                IllegalArgumentException.class,
                () -> MySqlSourceReader.normalizeSslModeForMysql("DISABLE"));
    }

    // A JSON resume offset carrying file/pos AND a multi-interval gtid set must keep the gtids
    // (and a non-null kind) through generateMySqlConfig, not just file/pos.
    @Test
    void jsonOffsetWithGtidsPreservesMultiIntervalGtidSet() throws Exception {
        String gtid = SERVER_UUID + ":1-3:5-7";
        BinlogOffset off =
                startupBinlogOffset(
                        "{\"file\":\"mysql-bin.000004\",\"pos\":\"1024\",\"gtids\":\""
                                + gtid
                                + "\"}");
        assertEquals(gtid, off.getGtidSet());
        assertNotNull(off.getOffsetKind());
        assertEquals(
                2, new GtidSet(off.getGtidSet()).getUUIDSet(SERVER_UUID).getIntervals().size());
    }

    // A gtid-only JSON offset (no file/pos) is accepted, matching Flink CDC's specific-offset rules.
    @Test
    void jsonOffsetGtidOnlyIsAccepted() throws Exception {
        String gtid = SERVER_UUID + ":1-7";
        BinlogOffset off = startupBinlogOffset("{\"gtids\":\"" + gtid + "\"}");
        assertEquals(gtid, off.getGtidSet());
        assertNotNull(off.getOffsetKind());
    }

    @Test
    void binlogSplitUsesGtidOnlyOffsetWithoutFallingBack() throws Exception {
        String gtid = SERVER_UUID + ":1-3:5-7";
        MySqlSourceReader reader = new MySqlSourceReader();
        TableId tableId = TableId.parse("testdb.t_test");
        reader.setTableSchemas(new HashMap<>(Map.of(tableId, tableChange(tableId, "id"))));
        JobBaseConfig config =
                new JobBaseConfig(
                        "job-1",
                        "MYSQL",
                        Map.of(
                                DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:3306/testdb",
                                DataSourceConfigKeys.USER, "u",
                                DataSourceConfigKeys.PASSWORD, "p",
                                DataSourceConfigKeys.DATABASE, "testdb",
                                DataSourceConfigKeys.TABLE, "t_test",
                                DataSourceConfigKeys.OFFSET, "initial"),
                        null);
        Method method =
                MySqlSourceReader.class.getDeclaredMethod(
                        "createBinlogSplit", Map.class, JobBaseConfig.class);
        method.setAccessible(true);
        Tuple2<?, ?> result =
                (Tuple2<?, ?>)
                        method.invoke(
                                reader,
                                Map.of("startingOffset", Map.of("gtids", gtid, "event", "7", "row", "3")),
                                config);
        BinlogOffset offset = ((MySqlBinlogSplit) result.f0).getStartingOffset();

        assertEquals(gtid, offset.getGtidSet());
        assertEquals(BinlogOffsetKind.SPECIFIC, offset.getOffsetKind());
        assertEquals("", offset.getFilename());
        assertEquals(0L, offset.getPosition());
        assertEquals(7L, offset.getRestartSkipEvents());
        assertEquals(3L, offset.getRestartSkipRows());
    }

    @Test
    void mysqlConfigIncludesSchemaChanges() throws Exception {
        MySqlSourceConfig config = sourceConfig("initial");

        assertTrue(config.isIncludeSchemaChanges());
    }

    @Test
    void snapshotConfigEnablesStreamingResults() throws Exception {
        assertEquals(Integer.MIN_VALUE, sourceConfig("initial").getFetchSize());
        assertEquals(Integer.MIN_VALUE, sourceConfig("snapshot").getFetchSize());
    }

    @Test
    void mysqlConfigCanDisableSchemaChanges() throws Exception {
        Map<String, String> overrides = new HashMap<>();
        overrides.put(DataSourceConfigKeys.SCHEMA_CHANGE_ENABLED, "false");
        MySqlSourceConfig config = sourceConfig("initial", overrides);

        assertFalse(config.isIncludeSchemaChanges());
    }

    @Test
    void mysqlHeartbeatContributesToRestartEventCount() throws Exception {
        MySqlSourceConfig config =
                sourceConfig(new MySqlSourceReader(), "initial", Map.of());

        assertFalse(
                config.getDbzConfiguration()
                        .getBoolean(EXCLUDE_HEARTBEAT_FROM_EVENT_COUNT));
    }

    @Test
    void preconvertedPrimaryKeyUpdateKeepsDeleteAndCreateOrder() throws Exception {
        var config = sourceConfig("initial").getMySqlConnectorConfig();
        MySqlOffsetContext offset = MySqlOffsetContext.initial(config);
        TableId table = new TableId("testdb", null, "t_test");
        offset.event(table, Instant.EPOCH);
        Schema schema = SchemaBuilder.struct().optional().field("id", Schema.INT32_SCHEMA).build();
        Envelope envelope = Envelope.defineSchema().withName("testdb.t_test.Envelope")
                .withRecord(schema).withSource(offset.getSourceInfoSchema()).build();
        StructGenerator noReconversion = data -> {
            throw new AssertionError("publisher converted a row twice");
        };
        TableSchema bound = new TableSchema(table, schema, noReconversion, envelope, schema, noReconversion);
        Struct before = new Struct(schema).put("id", 1);
        Struct after = new Struct(schema).put("id", 2);
        var emitter = new MySqlConvertedRowEmitter(
                new MySqlPartition(config.getLogicalName()), offset, Clock.SYSTEM, Operation.UPDATE,
                new Serializable[] {1}, new Serializable[] {2}, new ConvertedRow(before, after, before, after, null));
        List<Operation> operations = new ArrayList<>();
        emitter.emitChangeRecords(bound, (partition, ignored, op, key, value, position, headers) -> {
            operations.add(op);
            assertSame(op == Operation.DELETE ? before : after, key);
            assertSame(key, value.getStruct(op == Operation.DELETE ? "before" : "after"));
            assertSame(offset, position);
            assertNotNull(headers);
        });
        assertEquals(List.of(Operation.DELETE, Operation.CREATE), operations);
    }

    @Test
    void failedConversionRethrowsOriginalErrorWithoutEmittingARow() throws Exception {
        var config = sourceConfig("initial").getMySqlConnectorConfig();
        var offset = MySqlOffsetContext.initial(config);
        var failure = new IllegalArgumentException("invalid column value");
        var emitter = new MySqlConvertedRowEmitter(
                new MySqlPartition(config.getLogicalName()), offset, Clock.SYSTEM, Operation.CREATE,
                null, new Serializable[] {1}, new ConvertedRow(null, null, null, null, failure));
        Schema schema = SchemaBuilder.struct().field("id", Schema.INT32_SCHEMA).build();
        var table = new TableSchema(new TableId("testdb", null, "t_test"),
                schema, row -> null, null, schema, row -> null);
        var thrown = assertThrows(IllegalArgumentException.class, () -> emitter.emitChangeRecords(
                table, (partition, ignored, op, key, value, position, headers) -> {
                    throw new AssertionError("failed conversion emitted a row");
                }));
        assertSame(failure, thrown);
    }

    @Test
    void binlogSettingsDoNotAffectSnapshotBackfill() throws Exception {
        MySqlSourceReader reader =
                new MySqlSourceReader() {
                    @Override
                    boolean isPolarDb(MySqlSourceConfig config, String jobId) {
                        return false;
                    }
                };
        Map<String, String> settings =
                Map.of(DataSourceConfigKeys.EVENT_PARSER_THREADS, "4",
                        DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY, "32",
                        DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES, "true");
        var snapshot = sourceConfig(reader, "initial", settings, true, false).getDbzConfiguration();
        assertNull(snapshot.getString(DataSourceConfigKeys.EVENT_PARSER_THREADS));
        assertNull(snapshot.getString(DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY));
        assertNull(snapshot.getString(DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES));
        var binlog = sourceConfig(reader, "initial", settings, true, true).getDbzConfiguration();
        assertEquals("4", binlog.getString(DataSourceConfigKeys.EVENT_PARSER_THREADS));
        assertEquals("32", binlog.getString(DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY));
        assertEquals("true", binlog.getString(DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES));
    }

    @Test
    void missingReaderWithoutReleaseIsStillAnError() {
        MySqlSourceReader reader = new MySqlSourceReader();
        RuntimeException error = assertThrows(RuntimeException.class, reader::pollRecords);
        assertEquals("No active snapshot or binlog reader available", error.getMessage());
    }

    @Test
    void legacyServerTimezoneUsesTheSameConnectionTimeZone() throws Exception {
        MySqlSourceConfig config = sourceConfig("initial", Map.of(
                DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:3306/testdb?serverTimezone=Asia/Shanghai"));
        assertEquals("Asia/Shanghai", config.getServerTimeZone());
        assertEquals(config.getServerTimeZone(),
                config.getDbzConfiguration().getString("database.connectionTimeZone"));
    }

    @Test
    void streamingReaderUsesDefaultBinlogSettings() throws Exception {
        var defaults = sourceConfig(new MySqlSourceReader(), "initial", Map.of(), false, true)
                .getDbzConfiguration();
        assertEquals("1", defaults.getString(DataSourceConfigKeys.EVENT_PARSER_THREADS));
        assertEquals("128", defaults.getString(DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY));
        assertEquals("false", defaults.getString(DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES));
    }

    @Test
    void oceanBaseHeartbeatDoesNotContributeToRestartEventCount() throws Exception {
        MySqlSourceConfig config =
                sourceConfig(new OceanBaseSourceReader(), "initial", Map.of());

        assertTrue(
                config.getDbzConfiguration()
                        .getBoolean(EXCLUDE_HEARTBEAT_FROM_EVENT_COUNT));
    }

    @Test
    void readerConfigsDetectSourceOnceAndIncludeTheFirstResult() throws Exception {
        for (boolean polarDb : new boolean[] {false, true}) {
            AtomicInteger queries = new AtomicInteger();
            MySqlSourceReader reader =
                    new MySqlSourceReader() {
                        @Override
                        boolean isPolarDb(MySqlSourceConfig config, String jobId) {
                            queries.incrementAndGet();
                            return polarDb;
                        }
                    };
            sourceConfig(reader, "initial", Map.of());
            assertEquals(0, queries.get());

            for (String offset :
                    List.of("initial", "snapshot", "{\"file\":\"mysql-bin.000004\",\"pos\":\"1024\"}")) {
                MySqlSourceConfig config = sourceConfig(reader, offset, Map.of(), true);
                assertEquals(
                        polarDb,
                        config.getMySqlConnectorConfig()
                                .getConfig()
                                .getBoolean(VECTOR_METADATA_USES_TAG_12));
            }
            assertEquals(1, queries.get());
        }
    }

    @Test
    void failedSourceDetectionDoesNotCacheMySqlFallback() throws Exception {
        AtomicInteger queries = new AtomicInteger();
        MySqlSourceReader reader =
                new MySqlSourceReader() {
                    @Override
                    boolean isPolarDb(MySqlSourceConfig config, String jobId) {
                        if (queries.incrementAndGet() == 1) {
                            throw new RuntimeException("probe failed");
                        }
                        return true;
                    }
                };
        InvocationTargetException error =
                assertThrows(
                        InvocationTargetException.class,
                        () -> sourceConfig(reader, "initial", Map.of(), true));
        assertEquals("probe failed", error.getCause().getMessage());
        assertTrue(
                sourceConfig(reader, "initial", Map.of(), true)
                        .getMySqlConnectorConfig()
                        .getConfig()
                        .getBoolean(VECTOR_METADATA_USES_TAG_12));
        assertEquals(2, queries.get());
    }

    @Test
    void snapshotSplitContainsOnlyCurrentTableSchema() throws Exception {
        TableId tableId = TableId.parse("testdb.orders");
        TableId otherTableId = TableId.parse("testdb.other_orders");
        TableChanges.TableChange tableChange = tableChange(tableId, "pk");
        Map<TableId, TableChanges.TableChange> tableSchemas = new HashMap<>();
        tableSchemas.put(tableId, tableChange);
        tableSchemas.put(otherTableId, tableChange(otherTableId, "other_id"));

        MySqlSourceReader reader =
                new MySqlSourceReader() {
                    @Override
                    protected Class<?> probeSplitKeyClass(
                            TableId ignoredTableId,
                            Column ignoredSplitColumn,
                            JobBaseConfig ignoredJobConfig) {
                        return Integer.class;
                    }
                };
        reader.setTableSchemas(tableSchemas);

        Method method =
                MySqlSourceReader.class.getDeclaredMethod(
                        "createSnapshotSplit", Map.class, JobBaseConfig.class);
        method.setAccessible(true);
        MySqlSnapshotSplit split =
                (MySqlSnapshotSplit)
                        method.invoke(
                                reader,
                                snapshotOffset("testdb.orders", "pk"),
                                new JobBaseConfig("job-1", "MYSQL", Map.of(), null));

        assertEquals(tableId, split.getTableId());
        assertEquals(Map.of(tableId, tableChange), split.getTableSchemas());
        assertFalse(split.getTableSchemas().containsKey(otherTableId));
        assertEquals(2, reader.getTableSchemas().size());
        assertTrue(reader.getTableSchemas().containsKey(tableId));
        assertTrue(reader.getTableSchemas().containsKey(otherTableId));
    }

    @Test
    void mysqlConfigRegistersYearConverterOnlyWhenYearIsDateTypeIsFalse() throws Exception {
        MySqlSourceConfig falseConfig =
                sourceConfig(
                        "initial",
                        Map.of(
                                DataSourceConfigKeys.JDBC_URL,
                                "jdbc:mysql://localhost:3306/testdb?yearIsDateType=false"));

        assertEquals("dorisYear", falseConfig.getDbzProperties().getProperty("converters"));
        assertEquals(
                "org.apache.doris.cdcclient.source.reader.mysql.MySqlYearConverter",
                falseConfig.getDbzProperties().getProperty("dorisYear.type"));

        MySqlSourceConfig trueConfig =
                sourceConfig(
                        "initial",
                        Map.of(
                                DataSourceConfigKeys.JDBC_URL,
                                "jdbc:mysql://localhost:3306/testdb?yearIsDateType=true"));
        assertNull(trueConfig.getDbzProperties().getProperty("converters"));
        assertNull(trueConfig.getDbzProperties().getProperty("dorisYear.type"));

        MySqlSourceConfig missingConfig = sourceConfig("initial");
        assertNull(missingConfig.getDbzProperties().getProperty("converters"));
        assertNull(missingConfig.getDbzProperties().getProperty("dorisYear.type"));
    }

    // Drive the real generateMySqlConfig JSON-offset path and return the rebuilt startup offset.
    private BinlogOffset startupBinlogOffset(String offsetJson) throws Exception {
        return sourceConfig(offsetJson).getStartupOptions().binlogOffset;
    }

    private MySqlSourceConfig sourceConfig(String offset) throws Exception {
        return sourceConfig(offset, Map.of());
    }

    private MySqlSourceConfig sourceConfig(String offset, Map<String, String> overrides)
            throws Exception {
        return sourceConfig(new MySqlSourceReader(), offset, overrides);
    }

    private MySqlSourceConfig sourceConfig(
            MySqlSourceReader reader, String offset, Map<String, String> overrides)
            throws Exception {
        return sourceConfig(reader, offset, overrides, false);
    }

    private MySqlSourceConfig sourceConfig(
            MySqlSourceReader reader,
            String offset,
            Map<String, String> overrides,
            boolean detectPolarDb)
            throws Exception {
        return sourceConfig(reader, offset, overrides, detectPolarDb, false);
    }

    private MySqlSourceConfig sourceConfig(
            MySqlSourceReader reader,
            String offset,
            Map<String, String> overrides,
            boolean detectPolarDb,
            boolean isStreamingReader)
            throws Exception {
        Map<String, String> cfg = new HashMap<>();
        cfg.put(DataSourceConfigKeys.JDBC_URL, "jdbc:mysql://localhost:3306/testdb");
        cfg.put(DataSourceConfigKeys.USER, "u");
        cfg.put(DataSourceConfigKeys.PASSWORD, "p");
        cfg.put(DataSourceConfigKeys.DATABASE, "testdb");
        cfg.put(DataSourceConfigKeys.TABLE, "t_test");
        cfg.put(DataSourceConfigKeys.OFFSET, offset);
        cfg.putAll(overrides);
        Method m =
                MySqlSourceReader.class.getDeclaredMethod(
                        "generateMySqlConfig", Map.class, String.class, int.class, boolean.class, boolean.class);
        m.setAccessible(true);
        return (MySqlSourceConfig) m.invoke(reader, cfg, "job-1", 0, detectPolarDb, isStreamingReader);
    }

    private static Map<String, Object> snapshotOffset(String tableId, String splitKey) {
        Map<String, Object> offset = new HashMap<>();
        offset.put("splitId", tableId + ":0");
        offset.put("tableId", tableId);
        offset.put("splitKey", List.of(splitKey));
        offset.put("splitStart", new Object[] {1});
        offset.put("splitEnd", new Object[] {10});
        return offset;
    }

    private static TableChanges.TableChange tableChange(TableId tableId, String splitKey) {
        TableEditor editor = Table.editor().tableId(tableId);
        editor.addColumns(
                Column.editor()
                        .name(splitKey)
                        .type("INT")
                        .jdbcType(Types.INTEGER)
                        .optional(false)
                        .create());
        editor.setPrimaryKeyNames(splitKey);
        return new TableChanges.TableChange(TableChanges.TableChangeType.CREATE, editor.create());
    }
}
