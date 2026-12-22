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

package org.apache.doris.cdcclient.source.reader;

import org.apache.doris.cdcclient.source.deserialize.DeserializeResult;
import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.job.cdc.request.CompareOffsetRequest;
import org.apache.doris.job.cdc.request.FetchEndOffsetRequest;
import org.apache.doris.job.cdc.request.FetchTableSplitsRequest;
import org.apache.doris.job.cdc.request.JobBaseConfig;
import org.apache.doris.job.cdc.request.JobBaseRecordRequest;
import org.apache.doris.job.cdc.response.FetchEndOffsetResult;
import org.apache.doris.job.cdc.split.AbstractSourceSplit;
import org.apache.doris.job.cdc.split.BinlogSplit;

import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.kafka.connect.source.SourceRecord;

import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;

/** Source Reader Interface */
public interface SourceReader {
    String SPLIT_ID = "splitId";

    static boolean isBinlogSplitMeta(Map<String, Object> meta) {
        if (meta == null || meta.isEmpty()) {
            throw new IllegalArgumentException("Offset metadata is missing.");
        }
        return BinlogSplit.BINLOG_SPLIT_ID.equals(meta.get(SPLIT_ID));
    }

    /** Initialization, called when the program starts */
    void initialize(String jobId, DataSource dataSource, Map<String, String> config);

    /**
     * Provision job-scoped source resources (PG slot/publication) once on first open; rebuilds must
     * not recreate them.
     */
    default void createSourceResources(
            String jobId, DataSource dataSource, Map<String, String> config) {}

    /** Divide the data to be read. For example: split mysql to chunks */
    List<AbstractSourceSplit> getSourceSplits(FetchTableSplitsRequest config);

    /** Synchronous requests do not claim a reader or wait for snapshot slots. */
    default SplitReadResult prepareAndSubmitSplit(JobBaseRecordRequest baseReq) throws Exception {
        return prepareAndSubmitSplit(baseReq, null);
    }

    /** Scheduled tasks pass the task ID used to claim the reader. */
    SplitReadResult prepareAndSubmitSplit(JobBaseRecordRequest baseReq, String ownerTaskId)
            throws Exception;

    /** Consume the returned iterator before polling the next batch. */
    Iterator<SourceRecord> pollRecords() throws Exception;

    /** Extract offset information from snapshot split state. */
    Map<String, String> extractSnapshotStateOffset(Object splitState);

    /** Extract offset information from binlog split states. */
    Map<String, String> extractBinlogStateOffset(Object splitState);

    /** Extract offset information from binlog split. */
    Map<String, String> extractBinlogOffset(SourceSplit splitState);

    /** Is the split a binlog split */
    boolean isBinlogSplit(SourceSplit split);

    /** Is the split a snapshot split */
    boolean isSnapshotSplit(SourceSplit split);

    /** Finish reading all split records */
    void finishSplitRecords();

    /** Get the end offset and latest source-log lag. */
    FetchEndOffsetResult fetchEndOffset(FetchEndOffsetRequest request);

    /** Compare the offsets */
    int compareOffset(CompareOffsetRequest compareOffsetRequest);

    /** Called when closing */
    void close(JobBaseConfig jobConfig);

    /**
     * Stop the reader engine and free its replication-slot connection, but keep the slot itself.
     */
    void release(JobBaseConfig jobConfig);

    DeserializeResult deserialize(Map<String, String> config, SourceRecord element)
            throws IOException;

    /**
     * Apply schema changes to the in-memory tableSchemas. Called after schema change is executed on
     * Doris.
     */
    default void applySchemaChange(Map<TableId, TableChanges.TableChange> updatedSchemas) {}

    /** Whether this request discovered schemas missing from the FE baseline. */
    boolean isSchemaReportRequired();

    /** Serialize current tableSchemas to JSON for persistence via commitOffset. */
    default String serializeTableSchemas() throws IOException {
        return null;
    }

    /**
     * Commits the given offset with the source database. Used by some source like Postgres to
     * indicate how far the source TX log can be discarded.
     */
    default void commitSourceOffset(String jobId, SourceSplit sourceSplit) {}

    /** Whether all snapshot splits have received their high-watermark event. */
    default boolean isSnapshotFinished() {
        return true;
    }
}
