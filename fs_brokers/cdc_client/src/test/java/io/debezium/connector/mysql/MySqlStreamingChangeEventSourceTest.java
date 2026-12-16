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

package io.debezium.connector.mysql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.doris.cdcclient.source.reader.mysql.debezium.FilteringRowsDeserializer.FilteredRowsEventData;
import org.apache.doris.job.cdc.DataSourceConfigKeys;

import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import io.debezium.config.Configuration;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.relational.TableId;
import io.debezium.relational.history.MemoryDatabaseHistory;
import io.debezium.util.Clock;
import io.debezium.util.SchemaNameAdjuster;
import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext.MySqlEventMetadataProvider;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;

class MySqlStreamingChangeEventSourceTest {

    @Test
    void oceanBaseHeartbeatDoesNotCompleteEvent() {
        assertFalse(
                MySqlStreamingChangeEventSource.shouldCompleteEvent(
                        true, EventType.HEARTBEAT));
    }

    @Test
    void oceanBaseBinlogEventCompletesEvent() {
        assertTrue(
                MySqlStreamingChangeEventSource.shouldCompleteEvent(
                        true, EventType.WRITE_ROWS));
    }

    @Test
    void mysqlHeartbeatKeepsExistingCompletionBehavior() {
        assertTrue(
                MySqlStreamingChangeEventSource.shouldCompleteEvent(
                        false, EventType.HEARTBEAT));
    }

    @Test
    void transactionBufferDisablesParallelConversion() {
        MySqlConnectorConfig config = configWithBuffer(8);
        try (var schema = DebeziumUtils.createMySqlDatabaseSchema(config, false)) {
            assertFalse(source(config, schema).isParallelConversionEnabled());
        }
    }

    @Test
    void filteredEventClearsRestartRowBeforeNextEvent() throws Exception {
        MySqlConnectorConfig config = configWithBuffer(0);
        try (var schema = DebeziumUtils.createMySqlDatabaseSchema(config, false)) {
            var source = source(config, schema);
            assertTrue(source.isParallelConversionEnabled());
            MySqlOffsetContext offset = MySqlOffsetContext.initial(config);
            offset.setInitialSkips(0, 3);
            // Seed the restart state normally loaded by execute(), without opening a connection.
            Field startingRow = MySqlStreamingChangeEventSource.class.getDeclaredField("startingRowNumber");
            startingRow.setAccessible(true);
            startingRow.setInt(source, offset.rowsToSkipUponRestart());
            assertEquals(3, startingRow.getInt(source));
            EventHeaderV4 header = new EventHeaderV4();
            header.setEventType(EventType.EXT_WRITE_ROWS);
            Event filtered = new Event(header, new FilteredRowsEventData(new TableId("db", null, "other")));
            source.handleInsert(new MySqlPartition(config.getLogicalName()), offset, filtered);
            assertEquals(0, startingRow.getInt(source));
        }
    }

    private static MySqlConnectorConfig configWithBuffer(int capacity) {
        return new MySqlConnectorConfig(Configuration.create()
                .with("database.hostname", "localhost")
                .with("database.server.name", "mysql_test")
                .with("database.user", "test")
                .with("database.ssl.mode", "disabled")
                .with(MySqlConnectorConfig.DATABASE_HISTORY, MemoryDatabaseHistory.class.getName())
                .with(MySqlConnectorConfig.BUFFER_SIZE_FOR_BINLOG_READER, capacity)
                .with(DataSourceConfigKeys.EVENT_PARSER_THREADS, 2)
                .with(DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES, true)
                .build());
    }

    private static MySqlStreamingChangeEventSource source(
            MySqlConnectorConfig config, MySqlDatabaseSchema schema) {
        var context = new MySqlTaskContext(config, schema);
        var queue = new ChangeEventQueue.Builder<DataChangeEvent>().maxQueueSize(8).build();
        var metadata = new MySqlEventMetadataProvider();
        var dispatcher = new EventDispatcher<MySqlPartition, TableId>(
                config, context.getTopicSelector(), schema, queue,
                config.getTableFilters().dataCollectionFilter(), DataChangeEvent::new,
                metadata, SchemaNameAdjuster.create());
        return new MySqlStreamingChangeEventSource(
                config, null, dispatcher, null, Clock.SYSTEM, context,
                new MySqlStreamingChangeEventSourceMetrics(context, queue, metadata));
    }
}
