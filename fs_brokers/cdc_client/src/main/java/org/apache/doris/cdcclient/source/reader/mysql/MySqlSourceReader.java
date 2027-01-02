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

import org.apache.doris.cdcclient.source.deserialize.DeserializeResult;
import org.apache.doris.cdcclient.source.deserialize.MySqlDebeziumJsonDeserializer;
import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.cdcclient.source.reader.AbstractCdcSourceReader;
import org.apache.doris.cdcclient.source.reader.SnapshotReaderContext;
import org.apache.doris.cdcclient.source.reader.SplitReadResult;
import org.apache.doris.cdcclient.source.reader.SplitRecords;
import org.apache.doris.cdcclient.utils.ConfigUtil;
import org.apache.doris.cdcclient.utils.SmallFileMgr;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.request.CompareOffsetRequest;
import org.apache.doris.job.cdc.request.FetchEndOffsetRequest;
import org.apache.doris.job.cdc.request.FetchTableSplitsRequest;
import org.apache.doris.job.cdc.request.JobBaseConfig;
import org.apache.doris.job.cdc.request.JobBaseRecordRequest;
import org.apache.doris.job.cdc.response.FetchEndOffsetResult;
import org.apache.doris.job.cdc.split.AbstractSourceSplit;
import org.apache.doris.job.cdc.split.BinlogSplit;
import org.apache.doris.job.cdc.split.SnapshotSplit;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.cdc.common.utils.Preconditions;
import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.BinlogSplitReader;
import org.apache.flink.cdc.connectors.mysql.debezium.reader.SnapshotSplitReader;
import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext;
import org.apache.flink.cdc.connectors.mysql.schema.MySqlSchema;
import org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlChunkSplitter;
import org.apache.flink.cdc.connectors.mysql.source.assigners.state.ChunkSplitterState;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.config.ServerIdRange;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffsetKind;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffsetUtils;
import org.apache.flink.cdc.connectors.mysql.source.split.FinishedSnapshotSplitInfo;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSnapshotSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.SourceRecords;
import org.apache.flink.cdc.connectors.mysql.source.utils.ChunkUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.StatementUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.TableDiscoveryUtils;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.types.logical.RowType;
import org.apache.kafka.connect.source.SourceRecord;

import java.io.IOException;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static io.debezium.connector.mysql.MySqlStreamingChangeEventSource.EXCLUDE_HEARTBEAT_FROM_EVENT_COUNT;
import static io.debezium.connector.mysql.MySqlStreamingChangeEventSource.VECTOR_METADATA_USES_TAG_12;
import static org.apache.doris.cdcclient.common.Constants.DEBEZIUM_HEARTBEAT_INTERVAL_MS;
import static org.apache.doris.cdcclient.utils.ConfigUtil.is13Timestamp;
import static org.apache.doris.cdcclient.utils.ConfigUtil.isJson;
import static org.apache.doris.cdcclient.utils.ConfigUtil.toStringMap;
import static org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlBinlogSplitAssigner.BINLOG_SPLIT_ID;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.mysql.cj.conf.ConnectionUrl;
import com.mysql.cj.conf.PropertyKey;
import io.debezium.config.Configuration;
import io.debezium.connector.mysql.MySqlConnection;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.document.Array;
import io.debezium.relational.Column;
import io.debezium.relational.TableId;
import io.debezium.relational.history.HistoryRecord;
import io.debezium.relational.history.TableChanges;
import lombok.Data;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Data
public class MySqlSourceReader extends AbstractCdcSourceReader {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlSourceReader.class);
    private static ObjectMapper objectMapper = new ObjectMapper();

    // Support for multiple snapshot splits with Round-Robin polling
    private List<
                    SnapshotReaderContext<
                            MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>>
            snapshotReaderContexts;
    private Set<String> completedSplitIds = ConcurrentHashMap.newKeySet();

    // Parallel polling support
    private ExecutorService snapshotPollExecutor;
    private volatile List<CompletableFuture<PollResult>> activePollFutures;

    // Binlog reader (single reader for binlog split)
    private BinlogSplitReader binlogReader;
    private MySqlBinlogSplit binlogSplit;
    private MySqlBinlogSplitState binlogSplitState;
    // Null until detected; snapshot and binlog preparation serialize the first query.
    private volatile Boolean vectorMetadataUsesTag12;

    public MySqlSourceReader() {
        this.serializer = new MySqlDebeziumJsonDeserializer();
        this.snapshotReaderContexts = new CopyOnWriteArrayList<>();
    }

    /** Whether server heartbeat events should be excluded from the restart event count. */
    protected boolean excludeHeartbeatFromEventCount() {
        return false;
    }

    @Override
    public void initialize(String jobId, DataSource dataSource, Map<String, String> config) {
        this.serializer.init(config);
    }

    /**
     * Fetch a batch of snapshot splits by driving flink-cdc {@link MySqlChunkSplitter} directly.
     *
     * <p>Stateless: each RPC rebuilds the splitter from (table, nextSplitStart, nextSplitId)
     * supplied by FE, splits up to {@code batchSize} chunks, then closes. Note: evenly-distributed
     * PKs go through a single splitChunks() call returning all chunks at once, so batchSize is only
     * effective on the uneven path.
     *
     * <p>FE decides when snapshots are needed, including for tables added to an incremental job.
     */
    @Override
    public List<AbstractSourceSplit> getSourceSplits(FetchTableSplitsRequest ftsReq) {
        LOG.info(
                "Get table {} splits for job {} (nextSplitId={}, nextSplitStart={})",
                ftsReq.getSnapshotTable(),
                ftsReq.getJobId(),
                ftsReq.getNextSplitId(),
                java.util.Arrays.toString(ftsReq.getNextSplitStart()));
        MySqlSourceConfig sourceConfig = getSourceConfig(ftsReq);
        String database = ftsReq.getConfig().get(DataSourceConfigKeys.DATABASE);
        TableId tableId = TableId.parse(database + "." + ftsReq.getSnapshotTable());
        int batchSize = ftsReq.getBatchSize() == null ? 100 : ftsReq.getBatchSize();

        boolean isCaseSensitive;
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
            isCaseSensitive = DebeziumUtils.isTableIdCaseSensitive(jdbc);
        } catch (SQLException e) {
            throw new RuntimeException("Failed to query table id case sensitivity", e);
        }
        MySqlSchema mySqlSchema = new MySqlSchema(sourceConfig, isCaseSensitive);
        MySqlPartition partition =
                new MySqlPartition(sourceConfig.getMySqlConnectorConfig().getLogicalName());

        ChunkSplitterState state =
                buildChunkSplitterState(sourceConfig, tableId, ftsReq, mySqlSchema, partition);
        MySqlChunkSplitter splitter = new MySqlChunkSplitter(mySqlSchema, sourceConfig, state);

        try {
            splitter.open();
            List<AbstractSourceSplit> result = new ArrayList<>();
            while (result.size() < batchSize) {
                List<MySqlSnapshotSplit> chunks = splitter.splitChunks(partition, tableId);
                for (MySqlSnapshotSplit chunk : chunks) {
                    result.add(toDorisSnapshotSplit(chunk));
                }
                if (!splitter.hasNextChunk()) {
                    break;
                }
            }
            LOG.info(
                    "Fetched {} splits for table {} (resume nextSplitId={}); hasNextChunk={}",
                    result.size(),
                    tableId,
                    ftsReq.getNextSplitId(),
                    splitter.hasNextChunk());
            return result;
        } catch (Exception e) {
            throw new RuntimeException("Failed to generate splits for " + tableId, e);
        } finally {
            try {
                splitter.close();
            } catch (Exception e) {
                LOG.warn("Failed to close splitter for {}", tableId, e);
            }
        }
    }

    /**
     * null start -> NO_SPLITTING_TABLE_STATE (analyze + maybe evenly); non-null -> resume
     * mid-table. Cast pkValues[0] back to the JDBC driver's natural type (JSON round-trip
     * downgrades types).
     */
    private ChunkSplitterState buildChunkSplitterState(
            MySqlSourceConfig sourceConfig,
            TableId tableId,
            FetchTableSplitsRequest ftsReq,
            MySqlSchema mySqlSchema,
            MySqlPartition partition) {
        Object[] pkValues = ftsReq.getNextSplitStart();
        if (pkValues == null || pkValues.length == 0) {
            return ChunkSplitterState.NO_SPLITTING_TABLE_STATE;
        }
        Column splitColumn;
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
            splitColumn =
                    ChunkUtils.getChunkKeyColumn(
                            mySqlSchema.getTableSchema(partition, jdbc, tableId).getTable(),
                            sourceConfig.getChunkKeyColumns());
        } catch (Exception e) {
            throw new RuntimeException("Failed to resolve split column for " + tableId, e);
        }
        Class<?> targetClass = resolveSplitKeyClass(tableId, splitColumn, ftsReq);
        Object[] castStart = convertBounds(pkValues, targetClass, objectMapper);
        int splitId = ftsReq.getNextSplitId() == null ? 0 : ftsReq.getNextSplitId();
        return new ChunkSplitterState(
                tableId, ChunkSplitterState.ChunkBound.middleOf(castStart[0]), splitId);
    }

    /**
     * flink-cdc MySqlSnapshotSplit -> Doris SnapshotSplit (drops splitKeyType, keeps field names).
     */
    private SnapshotSplit toDorisSnapshotSplit(MySqlSnapshotSplit chunk) {
        return new SnapshotSplit(
                chunk.splitId(),
                chunk.getTableId().identifier(),
                chunk.getSplitKeyType().getFieldNames(),
                chunk.getSplitStart(),
                chunk.getSplitEnd(),
                null);
    }

    @Override
    public SplitReadResult prepareAndSubmitSplit(JobBaseRecordRequest baseReq) throws Exception {
        // Load tableSchemas from FE if available (avoids re-discover on restart).
        tryLoadTableSchemasFromRequest(baseReq);
        Map<String, Object> offsetMeta = baseReq.getMeta();
        if (offsetMeta == null || offsetMeta.isEmpty()) {
            throw new RuntimeException("Offset metadata is missing.");
        }

        LOG.info("Job {} read split records with offset: {}", baseReq.getJobId(), offsetMeta);

        String splitId = String.valueOf(offsetMeta.get(SPLIT_ID));
        if (BINLOG_SPLIT_ID.equals(splitId)) {
            // Binlog split mode
            return prepareBinlogSplit(offsetMeta, baseReq);
        } else {
            // Extract snapshot split list
            List<MySqlSnapshotSplit> snapshotSplits = extractSnapshotSplits(offsetMeta, baseReq);
            return prepareSnapshotSplits(snapshotSplits, baseReq);
        }
    }

    /**
     * Extract snapshot splits from meta.
     *
     * <p>Only supports format: {"splits": [{"splitId": "xxx", ...},...]}
     *
     * @return List of snapshot splits, or null if it's a binlog split
     */
    private List<MySqlSnapshotSplit> extractSnapshotSplits(
            Map<String, Object> offsetMeta, JobBaseRecordRequest baseReq)
            throws JsonProcessingException {

        // Check if it contains "splits" array
        Object splitsObj = offsetMeta.get("splits");
        if (splitsObj == null) {
            throw new RuntimeException("Invalid meta format: missing 'splits' array");
        }

        if (!(splitsObj instanceof List)) {
            throw new RuntimeException("Invalid meta format: 'splits' must be an array");
        }

        // Parse splits array
        List<Map<String, Object>> splitMetaList = (List<Map<String, Object>>) splitsObj;
        if (splitMetaList.isEmpty()) {
            throw new RuntimeException("Invalid meta format: 'splits' array is empty");
        }

        List<MySqlSnapshotSplit> snapshotSplits = new ArrayList<>();
        for (Map<String, Object> splitMeta : splitMetaList) {
            MySqlSnapshotSplit split = createSnapshotSplit(splitMeta, baseReq);
            snapshotSplits.add(split);
        }

        LOG.info("Extracted {} snapshot split(s) from meta", snapshotSplits.size());
        return snapshotSplits;
    }

    /** Prepare snapshot splits (unified handling for single or multiple splits) */
    private synchronized SplitReadResult prepareSnapshotSplits(
            List<MySqlSnapshotSplit> splits, JobBaseRecordRequest baseReq) throws Exception {

        checkNotReleased();
        LOG.info("Preparing {} snapshot split(s) for reading", splits.size());

        // Cancel any active poll operations
        if (activePollFutures != null) {
            LOG.info(
                    "Cancelling {} active poll operations with jobId {}",
                    activePollFutures.size(),
                    baseReq.getJobId());
            activePollFutures.forEach(f -> f.cancel(true));
            activePollFutures.clear();
            activePollFutures = null;
        }

        // Close previous readers before clearing to avoid JDBC connection leak
        if (!this.snapshotReaderContexts.isEmpty()) {
            LOG.info(
                    "Closing {} previous snapshot readers before preparing new splits",
                    snapshotReaderContexts.size());
            for (SnapshotReaderContext<
                            MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                    context : snapshotReaderContexts) {
                if (context.getReader() != null) {
                    context.getReader().close();
                }
            }
        }
        this.snapshotReaderContexts.clear();
        this.completedSplitIds.clear();

        shutdownSnapshotPollExecutor();
        this.snapshotPollExecutor =
                Executors.newFixedThreadPool(
                        splits.size(),
                        r -> {
                            Thread t = new Thread(r);
                            t.setName("snapshot-reader-" + baseReq.getJobId() + "-" + t.getId());
                            t.setDaemon(true);
                            return t;
                        });

        List<CompletableFuture<Void>> futures = new ArrayList<>();

        // Create reader for each split and submit
        for (int i = 0; i < splits.size(); i++) {
            final int index = i;
            MySqlSnapshotSplit split = splits.get(i);

            // Create independent reader (each has its own Debezium queue)
            SnapshotSplitReader reader = getSnapshotSplitReader(baseReq, i);

            // Create split state
            MySqlSnapshotSplitState splitState = new MySqlSnapshotSplitState(split);

            // Save context using generic SnapshotReaderContext
            SnapshotReaderContext<MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                    context = new SnapshotReaderContext<>(split, reader, splitState);
            snapshotReaderContexts.add(context);

            futures.add(
                    CompletableFuture.runAsync(
                            () -> {
                                // Submit split (triggers async reading, data goes into reader's
                                // Debezium queue)
                                reader.submitSplit(split);
                                LOG.info(
                                        "Created reader {}/{} and submitted split: {} (table: {})",
                                        index + 1,
                                        splits.size(),
                                        split.splitId(),
                                        split.getTableId().identifier());
                            },
                            snapshotPollExecutor));
        }

        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();

        // Construct return result with all splits and states
        SplitReadResult result = new SplitReadResult();

        List<SourceSplit> allSplits = new ArrayList<>();
        Map<String, Object> allStates = new HashMap<>();

        for (SnapshotReaderContext<MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                context : snapshotReaderContexts) {
            MySqlSnapshotSplit split = context.getSplit();
            allSplits.add(split);
            allStates.put(split.splitId(), context.getSplitState());
        }

        result.setSplits(allSplits);
        result.setSplitStates(allStates);

        return result;
    }

    /** Prepare binlog split */
    private synchronized SplitReadResult prepareBinlogSplit(
            Map<String, Object> offsetMeta, JobBaseRecordRequest baseReq) throws Exception {
        checkNotReleased();
        Tuple2<MySqlSplit, Boolean> splitFlag = createBinlogSplit(offsetMeta, baseReq);
        MySqlBinlogSplit newBinlogSplit = (MySqlBinlogSplit) splitFlag.f0;

        // offset guard: reuse the live binlog reader only when the request start offset equals the
        // reader's real consumed position, so steady-state rounds skip reconnect + binlog
        // re-position.
        if (this.binlogReader != null && this.binlogSplitState != null) {
            BinlogOffset requestStart = newBinlogSplit.getStartingOffset();
            BinlogOffset readerPos = this.binlogSplitState.getStartingOffset();
            if (requestStart != null
                    && readerPos != null
                    && requestStart.compareTo(readerPos) == 0) {
                LOG.info(
                        "Reuse live binlog reader for job {} at offset {}",
                        baseReq.getJobId(),
                        requestStart);
                this.binlogSplit = newBinlogSplit;
                SplitReadResult reuseResult = new SplitReadResult();
                reuseResult.setSplits(Collections.singletonList(this.binlogSplit));
                Map<String, Object> reuseStates = new HashMap<>();
                reuseStates.put(this.binlogSplit.splitId(), this.binlogSplitState);
                reuseResult.setSplitStates(reuseStates);
                return reuseResult;
            }
            LOG.info(
                    "Rebuild binlog reader for job {}: requestStart={}, readerPos={}",
                    baseReq.getJobId(),
                    requestStart,
                    readerPos);
        }

        this.binlogSplit = newBinlogSplit;

        // Close previous binlog reader to release resources before creating a new one.
        // This prevents connection leaks when a cancelled task's reader is still active
        // while a new task arrives.
        if (this.binlogReader != null) {
            LOG.info(
                    "Closing previous binlog reader before creating new one for job {}",
                    baseReq.getJobId());
            this.binlogReader.close();
            this.binlogReader = null;
        }

        this.binlogReader = getBinlogSplitReader(baseReq);

        LOG.info("Prepare binlog split: {}", this.binlogSplit.toString());

        this.binlogReader.submitSplit(this.binlogSplit);
        this.binlogSplitState = new MySqlBinlogSplitState(this.binlogSplit);

        SplitReadResult result = new SplitReadResult();
        result.setSplits(Collections.singletonList(this.binlogSplit));

        Map<String, Object> statesMap = new HashMap<>();
        statesMap.put(this.binlogSplit.splitId(), this.binlogSplitState);
        result.setSplitStates(statesMap);

        return result;
    }

    @Override
    public Iterator<SourceRecord> pollRecords() throws Exception {
        if (!snapshotReaderContexts.isEmpty()) {
            // Snapshot split mode
            return pollRecordsFromSnapshotReaders();
        } else if (binlogReader != null) {
            // Binlog split mode
            return pollRecordsFromBinlogReader();
        } else {
            checkNotReleased();
            throw new RuntimeException("No active snapshot or binlog reader available");
        }
    }

    /**
     * Poll records from multiple snapshot readers in parallel. Uses CompletableFuture.anyOf() to
     * return data from the first completed reader.
     *
     * <p>This implementation starts parallel polling on first call, then incrementally returns
     * results as each reader completes, improving response latency.
     */
    private Iterator<SourceRecord> pollRecordsFromSnapshotReaders() throws Exception {
        if (snapshotReaderContexts.isEmpty()) {
            return Collections.emptyIterator();
        }

        // A split is finished only after its high-watermark event has been consumed.
        refreshCompletedSplits();

        if (completedSplitIds.size() >= snapshotReaderContexts.size()) {
            LOG.info("All {} snapshot splits have been completed", snapshotReaderContexts.size());
            return Collections.emptyIterator();
        }

        // If no active polling, start new parallel polling round
        if (activePollFutures == null || activePollFutures.isEmpty()) {
            startParallelPolling();
        }

        // Wait for any reader to complete and return its data
        PollResult result = waitForAnyCompletion();

        if (result == null) {
            // All readers completed but no data available
            LOG.info("All snapshot splits have no data currently");
            activePollFutures = null;
            return Collections.emptyIterator();
        }

        // Return data from the first completed reader
        LOG.info(
                "{} Records received from snapshot split {}",
                result.sourceRecords.getSourceRecordList().size(),
                result.context.getSplit().splitId());

        SplitRecords splitRecords =
                new SplitRecords(
                        result.context.getSplit().splitId(), result.sourceRecords.iterator());

        return new FilteredRecordIterator(splitRecords, result.context.getSplitState());
    }

    /** Start parallel polling for all snapshot readers */
    private void startParallelPolling() {
        LOG.info(
                "Starting parallel polling for {} snapshot readers", snapshotReaderContexts.size());

        activePollFutures = new CopyOnWriteArrayList<>();

        for (int i = 0; i < snapshotReaderContexts.size(); i++) {
            final int index = i;
            SnapshotReaderContext<MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                    context = snapshotReaderContexts.get(index);
            // Skip splits already drained to high-watermark; otherwise their poll futures spin
            // returning null and starve siblings.
            if (completedSplitIds.contains(context.getSplit().splitId())) {
                continue;
            }

            CompletableFuture<PollResult> future =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    LOG.info("Polling from split {}", context.getSplit().splitId());
                                    Iterator<SourceRecords> dataIt =
                                            context.getReader().pollSplitRecords();

                                    if (dataIt != null && dataIt.hasNext()) {
                                        SourceRecords sourceRecords = dataIt.next();
                                        if (!sourceRecords.getSourceRecordList().isEmpty()) {
                                            return new PollResult(context, sourceRecords, index);
                                        }
                                    }
                                    LOG.info("No data from split {}", context.getSplit().splitId());
                                } catch (Exception e) {
                                    LOG.error(
                                            "Error polling from split {}",
                                            context.getSplit().splitId(),
                                            e);
                                    throw new RuntimeException(
                                            "Failed to poll split: " + context.getSplit().splitId(),
                                            e);
                                }
                                return null;
                            },
                            snapshotPollExecutor);

            activePollFutures.add(future);
        }
    }

    /**
     * Wait for any reader to complete and return its result. Removes completed futures from the
     * active list.
     *
     * @return PollResult from first completed reader with data, or null if all completed without
     *     data
     */
    private PollResult waitForAnyCompletion() throws Exception {
        List<CompletableFuture<PollResult>> snapshot = activePollFutures;
        while (snapshot != null && !snapshot.isEmpty()) {
            CompletableFuture<Object> anyOf =
                    CompletableFuture.anyOf(snapshot.toArray(new CompletableFuture[0]));

            anyOf.join(); // Wait for at least one to complete

            // Find and process completed futures
            for (CompletableFuture<PollResult> future : snapshot) {
                if (future.isDone()) {
                    snapshot.remove(future);
                    PollResult result = future.get();
                    if (result != null) {
                        // Split completion is determined later by splitState.getHighWatermark()
                        // != null, not by receiving a non-empty batch.
                        LOG.info(
                                "Got result from reader {}, {} futures remaining",
                                result.context.getSplit().splitId(),
                                snapshot.size());
                        return result;
                    }
                    // If result is null (no data), continue checking other futures
                }
            }
            snapshot = activePollFutures;
        }
        // All futures completed but none had data
        return null;
    }

    /** Result from polling a single snapshot reader */
    private static class PollResult {
        final SnapshotReaderContext<
                        MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                context;
        final SourceRecords sourceRecords;
        final int readerIndex;

        PollResult(
                SnapshotReaderContext<
                                MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                        context,
                SourceRecords sourceRecords,
                int readerIndex) {
            this.context = context;
            this.sourceRecords = sourceRecords;
            this.readerIndex = readerIndex;
        }
    }

    /** Poll records from binlog reader */
    private Iterator<SourceRecord> pollRecordsFromBinlogReader() throws InterruptedException {
        BinlogSplitReader reader = binlogReader;
        MySqlBinlogSplit split = binlogSplit;
        MySqlBinlogSplitState state = binlogSplitState;
        if (reader == null || split == null || state == null) {
            LOG.info("Binlog reader is null at poll start, returning empty");
            return Collections.emptyIterator();
        }

        Iterator<SourceRecords> dataIt = reader.pollSplitRecords();
        if (dataIt == null || !dataIt.hasNext()) {
            if (binlogReader == null) {
                LOG.info("Binlog reader is null after poll, returning empty");
            }
            return Collections.emptyIterator();
        }

        SourceRecords sourceRecords = dataIt.next();
        SplitRecords splitRecords = new SplitRecords(split.splitId(), sourceRecords.iterator());

        if (!sourceRecords.getSourceRecordList().isEmpty()) {
            LOG.info("{} Records received from binlog", sourceRecords.getSourceRecordList().size());
        }

        return new FilteredRecordIterator(splitRecords, state);
    }

    /**
     * refresh table changes after schema change
     *
     * @param element
     * @param jobId
     * @throws IOException
     */
    private void refreshTableChanges(SourceRecord element, Long jobId) throws IOException {
        HistoryRecord historyRecord = RecordUtils.getHistoryRecord(element);
        Array tableChanges = historyRecord.document().getArray(HistoryRecord.Fields.TABLE_CHANGES);
        TableChanges changes = TABLE_CHANGE_SERIALIZER.deserialize(tableChanges, true);
        Map<TableId, TableChanges.TableChange> tableChangeMap = this.getTableSchemas();
        if (tableChangeMap == null) {
            tableChangeMap = new ConcurrentHashMap<>();
            this.setTableSchemas(tableChangeMap);
        }
        for (TableChanges.TableChange tblChange : changes) {
            tableChangeMap.put(tblChange.getTable().id(), tblChange);
        }
    }

    private MySqlSnapshotSplit createSnapshotSplit(
            Map<String, Object> offset, JobBaseConfig jobConfig) throws JsonProcessingException {
        SnapshotSplit snapshotSplit = objectMapper.convertValue(offset, SnapshotSplit.class);
        TableId tableId = TableId.parse(snapshotSplit.getTableId());
        List<String> splitKeys = snapshotSplit.getSplitKey();
        TableChanges.TableChange tableChange = getTableSchema(tableId, jobConfig);
        Preconditions.checkNotNull(
                tableChange, "Can not find table " + tableId + " in job " + jobConfig.getJobId());
        // only support one split key
        String splitKey = splitKeys.get(0);
        Column splitColumn = tableChange.getTable().columnWithName(splitKey);
        Preconditions.checkNotNull(
                splitColumn,
                "Split key column "
                        + splitKey
                        + " not found in table "
                        + tableId
                        + " for job "
                        + jobConfig.getJobId());
        Class<?> keyClass = resolveSplitKeyClass(tableId, splitColumn, jobConfig);
        Object[] splitStart = convertBounds(snapshotSplit.getSplitStart(), keyClass, objectMapper);
        Object[] splitEnd = convertBounds(snapshotSplit.getSplitEnd(), keyClass, objectMapper);
        RowType splitType = ChunkUtils.getChunkKeyColumnType(splitColumn, false);
        MySqlSnapshotSplit split =
                new MySqlSnapshotSplit(
                        tableId,
                        snapshotSplit.getSplitId(),
                        splitType,
                        splitStart,
                        splitEnd,
                        null,
                        Collections.singletonMap(tableId, tableChange));
        return split;
    }

    private Tuple2<MySqlSplit, Boolean> createBinlogSplit(
            Map<String, Object> meta, JobBaseConfig config) {
        MySqlSourceConfig sourceConfig = getSourceConfig(config);
        // Added-table snapshots may finish before their schemas have been committed to FE.
        for (String table : sourceConfig.getTableList()) {
            getTableSchema(TableId.parse(table), config);
        }
        BinlogOffset offsetConfig = null;
        if (sourceConfig.getStartupOptions() != null) {
            offsetConfig = sourceConfig.getStartupOptions().binlogOffset;
        }
        BinlogSplit binlogSplit = objectMapper.convertValue(meta, BinlogSplit.class);
        List<FinishedSnapshotSplitInfo> finishedSnapshotSplitInfos = new ArrayList<>();
        BinlogOffset minOffsetFinishSplits = null;
        BinlogOffset maxOffsetFinishSplits = null;
        if (CollectionUtils.isNotEmpty(binlogSplit.getFinishedSplits())) {
            List<SnapshotSplit> splitWithHW = binlogSplit.getFinishedSplits();
            List<SnapshotSplit> assignedSplitLists =
                    splitWithHW.stream()
                            .sorted(Comparator.comparing(AbstractSourceSplit::getSplitId))
                            .toList();

            Map<TableId, TableChanges.TableChange> tableSchemas = getTableSchemas(config);
            for (SnapshotSplit split : assignedSplitLists) {
                // find the min binlog offset
                Map<String, String> offsetMap = split.getHighWatermark();
                BinlogOffset binlogOffset = new BinlogOffset(offsetMap);
                if (minOffsetFinishSplits == null || binlogOffset.isBefore(minOffsetFinishSplits)) {
                    minOffsetFinishSplits = binlogOffset;
                }
                if (maxOffsetFinishSplits == null || binlogOffset.isAfter(maxOffsetFinishSplits)) {
                    maxOffsetFinishSplits = binlogOffset;
                }
                TableId tid = TableId.parse(split.getTableId());
                TableChanges.TableChange tableChange = tableSchemas.get(tid);
                Preconditions.checkNotNull(
                        tableChange, "Can not find table " + tid + " in job " + config.getJobId());
                String splitKey = split.getSplitKey().get(0);
                Column splitColumn = tableChange.getTable().columnWithName(splitKey);
                Preconditions.checkNotNull(
                        splitColumn,
                        "Split key column "
                                + splitKey
                                + " not found in table "
                                + tid
                                + " for job "
                                + config.getJobId());
                Class<?> keyClass = resolveSplitKeyClass(tid, splitColumn, config);
                Object[] start = convertBounds(split.getSplitStart(), keyClass, objectMapper);
                Object[] end = convertBounds(split.getSplitEnd(), keyClass, objectMapper);
                finishedSnapshotSplitInfos.add(
                        new FinishedSnapshotSplitInfo(
                                tid, split.getSplitId(), start, end, binlogOffset));
            }
        }

        BinlogOffset startOffset;
        Map<String, String> lastOffsetMap =
                binlogSplit.getStartingOffset() == null
                        ? new HashMap<>()
                        : new HashMap<>(binlogSplit.getStartingOffset());
        if (!lastOffsetMap.containsKey(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY)
                && lastOffsetMap.containsKey(BinlogOffset.GTID_SET_KEY)) {
            BinlogOffset.ofGtidSet(lastOffsetMap.get(BinlogOffset.GTID_SET_KEY))
                    .getOffset()
                    .forEach(lastOffsetMap::putIfAbsent);
        }
        // ALTER offset may not contain "kind", supplement it for Flink CDC
        if (lastOffsetMap.containsKey(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY)
                && !lastOffsetMap.containsKey(BinlogOffset.OFFSET_KIND_KEY)) {
            lastOffsetMap.put(BinlogOffset.OFFSET_KIND_KEY, BinlogOffsetKind.SPECIFIC.name());
        }
        BinlogOffset lastOffset = new BinlogOffset(lastOffsetMap);
        if (minOffsetFinishSplits != null && lastOffset.getOffsetKind() == null) {
            startOffset = minOffsetFinishSplits;
        } else if (lastOffset.getOffsetKind() != null && lastOffset.getFilename() != null) {
            startOffset = lastOffset;
        } else if (offsetConfig != null) {
            LOG.warn(
                    "Falling back to startup config offset {}, meta offset was: {}",
                    offsetConfig,
                    lastOffsetMap);
            startOffset = offsetConfig;
        } else {
            LOG.warn(
                    "No valid offset found, falling back to earliest. meta offset was: {}",
                    lastOffsetMap);
            startOffset = BinlogOffset.ofEarliest();
        }

        boolean pureBinlogPhase = false;
        if (maxOffsetFinishSplits == null) {
            pureBinlogPhase = true;
        } else if (startOffset.isAtOrAfter(maxOffsetFinishSplits)) {
            // All the offsets of the current split are smaller than the offset of the binlog,
            // indicating that the binlog phase has been fully entered.
            pureBinlogPhase = true;
            LOG.info(
                    "The binlog phase has been fully entered, the current split is: {}",
                    startOffset);
        }

        MySqlBinlogSplit split =
                new MySqlBinlogSplit(
                        BINLOG_SPLIT_ID,
                        startOffset,
                        BinlogOffset.ofNonStopping(),
                        finishedSnapshotSplitInfos,
                        new HashMap<>(),
                        0);
        // filterTableSchema
        MySqlBinlogSplit binlogSplitFinal =
                MySqlBinlogSplit.fillTableSchemas(split.asBinlogSplit(), getTableSchemas(config));
        return Tuple2.of(binlogSplitFinal, pureBinlogPhase);
    }

    private SnapshotSplitReader getSnapshotSplitReader(JobBaseConfig config, int subtaskId) {
        MySqlSourceConfig sourceConfig = getSourceConfig(config, subtaskId);
        LOG.info(
                "MySQL CDC snapshot reader[{}] for job {} using server_id={}",
                subtaskId,
                config.getJobId(),
                sourceConfig.getServerIdRange().getServerId(subtaskId));
        final MySqlConnection jdbcConnection = DebeziumUtils.createMySqlConnection(sourceConfig);
        final BinaryLogClient binaryLogClient =
                DebeziumUtils.createBinaryClient(sourceConfig.getDbzConfiguration());
        final StatefulTaskContext statefulTaskContext =
                new StatefulTaskContext(sourceConfig, binaryLogClient, jdbcConnection);
        return new SnapshotSplitReader(statefulTaskContext, subtaskId);
    }

    private BinlogSplitReader getBinlogSplitReader(JobBaseConfig config) {
        MySqlSourceConfig sourceConfig =
                generateMySqlConfig(config.getConfig(), config.getJobId(), 0, true, true);
        final Configuration dbzConfig = sourceConfig.getDbzConfiguration();
        int readerTag = Math.abs(config.getJobId().hashCode());
        LOG.info(
                "MySQL CDC binlog reader for job {} using server_id={}, thread=binlog-reader-{},"
                        + " event_parser_threads={}, event_parser_queue_capacity={},"
                        + " parse_only_included_tables={}",
                config.getJobId(),
                sourceConfig.getServerIdRange().getStartServerId(),
                readerTag,
                dbzConfig.getString(DataSourceConfigKeys.EVENT_PARSER_THREADS),
                dbzConfig.getString(DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY),
                dbzConfig.getString(DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES));
        final MySqlConnection jdbcConnection = DebeziumUtils.createMySqlConnection(sourceConfig);
        final BinaryLogClient binaryLogClient = DebeziumUtils.createBinaryClient(dbzConfig);
        final StatefulTaskContext statefulTaskContext =
                new StatefulTaskContext(sourceConfig, binaryLogClient, jdbcConnection);
        return new BinlogSplitReader(statefulTaskContext, readerTag);
    }

    private MySqlSourceConfig getSourceConfig(JobBaseConfig config) {
        return generateMySqlConfig(config);
    }

    private MySqlSourceConfig getSourceConfig(JobBaseConfig config, int subtaskId) {
        return generateMySqlConfig(config.getConfig(), config.getJobId(), subtaskId, true, false);
    }

    private MySqlSourceConfig generateMySqlConfig(JobBaseConfig config) {
        return generateMySqlConfig(config.getConfig(), config.getJobId(), 0);
    }

    // Per-subtask config so each reader binds a distinct server_id from the resolved range.
    private MySqlSourceConfig generateMySqlConfig(
            Map<String, String> cdcConfig, String jobId, int subtaskId) {
        return generateMySqlConfig(cdcConfig, jobId, subtaskId, false, false);
    }

    private MySqlSourceConfig generateMySqlConfig(
            Map<String, String> cdcConfig,
            String jobId,
            int subtaskId,
            boolean detectPolarDb,
            boolean isStreamingReader) {
        MySqlSourceConfigFactory configFactory = new MySqlSourceConfigFactory();
        // Stream snapshot rows instead of buffering the entire split in Connector/J.
        configFactory.fetchSize(Integer.MIN_VALUE);
        ConnectionUrl cu =
                ConnectionUrl.getConnectionUrlInstance(
                        cdcConfig.get(DataSourceConfigKeys.JDBC_URL), null);
        configFactory.hostname(cu.getMainHost().getHost());
        configFactory.port(cu.getMainHost().getPort());
        configFactory.username(cdcConfig.get(DataSourceConfigKeys.USER));
        configFactory.password(cdcConfig.get(DataSourceConfigKeys.PASSWORD));
        String databaseName = cdcConfig.get(DataSourceConfigKeys.DATABASE);
        configFactory.databaseList(databaseName);
        int parallelism =
                Integer.parseInt(
                        cdcConfig.getOrDefault(
                                DataSourceConfigKeys.SNAPSHOT_PARALLELISM,
                                DataSourceConfigKeys.SNAPSHOT_PARALLELISM_DEFAULT));
        ServerIdRange serverIdRange =
                ConfigUtil.resolveServerIdRange(
                        jobId, parallelism, cdcConfig.get(DataSourceConfigKeys.SERVER_ID));
        configFactory.serverId(serverIdRange.toString());
        String serverTimeZone =
                ConfigUtil.getTimeZoneFromProps(cu.getOriginalProperties()).toString();
        configFactory.serverTimeZone(serverTimeZone);
        Properties dbzProps = ConfigUtil.getDefaultDebeziumProps();
        dbzProps.setProperty("database.connectionTimeZone", serverTimeZone);
        configFactory.debeziumProperties(dbzProps);

        boolean schemaChangeEnabled =
                Boolean.parseBoolean(
                        cdcConfig.getOrDefault(DataSourceConfigKeys.SCHEMA_CHANGE_ENABLED, "true"));
        configFactory.includeSchemaChanges(schemaChangeEnabled);

        // Set table list
        String[] tableList = ConfigUtil.getTableList(databaseName, cdcConfig);
        com.google.common.base.Preconditions.checkArgument(
                tableList.length >= 1, "include_tables or table is required");
        configFactory.tableList(tableList);

        // setting startMode
        String startupMode = cdcConfig.get(DataSourceConfigKeys.OFFSET);
        if (DataSourceConfigKeys.OFFSET_INITIAL.equalsIgnoreCase(startupMode)) {
            configFactory.startupOptions(StartupOptions.initial());
        } else if (DataSourceConfigKeys.OFFSET_SNAPSHOT.equalsIgnoreCase(startupMode)) {
            configFactory.startupOptions(StartupOptions.snapshot());
        } else if (DataSourceConfigKeys.OFFSET_EARLIEST.equalsIgnoreCase(startupMode)) {
            configFactory.startupOptions(StartupOptions.earliest());
            BinlogOffset binlogOffset =
                    initializeEffectiveOffset(
                            configFactory, StartupOptions.earliest().binlogOffset);
            configFactory.startupOptions(StartupOptions.specificOffset(binlogOffset));
        } else if (DataSourceConfigKeys.OFFSET_LATEST.equalsIgnoreCase(startupMode)) {
            configFactory.startupOptions(StartupOptions.latest());
            BinlogOffset binlogOffset =
                    initializeEffectiveOffset(configFactory, StartupOptions.latest().binlogOffset);
            configFactory.startupOptions(StartupOptions.specificOffset(binlogOffset));
        } else if (isJson(startupMode)) {
            // start from specific offset
            Map<String, String> offsetMap = toStringMap(startupMode);
            if (MapUtils.isEmpty(offsetMap)) {
                throw new RuntimeException("Incorrect offset " + startupMode);
            }
            boolean hasFilePosition =
                    offsetMap.containsKey(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY)
                            && offsetMap.containsKey(BinlogOffset.BINLOG_POSITION_OFFSET_KEY);
            boolean hasGtids = offsetMap.containsKey(BinlogOffset.GTID_SET_KEY);
            BinlogOffset binlogOffset;
            if (hasFilePosition) {
                // Keep the full map so gtids and other fields survive; supplement kind.
                offsetMap.putIfAbsent(
                        BinlogOffset.OFFSET_KIND_KEY, BinlogOffsetKind.SPECIFIC.name());
                binlogOffset = new BinlogOffset(offsetMap);
            } else if (hasGtids) {
                // ofGtidSet seeds placeholder file/pos and kind, like Flink CDC.
                binlogOffset = BinlogOffset.ofGtidSet(offsetMap.get(BinlogOffset.GTID_SET_KEY));
            } else {
                throw new RuntimeException("Incorrect offset " + startupMode);
            }
            configFactory.startupOptions(StartupOptions.specificOffset(binlogOffset));
        } else if (is13Timestamp(startupMode)) {
            // start from timestamp
            Long ts = Long.parseLong(startupMode);
            BinlogOffset binlogOffset =
                    initializeEffectiveOffset(
                            configFactory, StartupOptions.timestamp(ts).binlogOffset);
            configFactory.startupOptions(StartupOptions.specificOffset(binlogOffset));
        } else {
            throw new RuntimeException("Unknown offset " + startupMode);
        }

        Properties jdbcProperteis = new Properties();
        jdbcProperteis.putAll(cu.getOriginalProperties());
        configFactory.jdbcProperties(jdbcProperteis);

        // Snapshot backfill also reads binlog, but must stop at the split's high watermark.
        if (isStreamingReader) {
            dbzProps.setProperty(
                    DataSourceConfigKeys.EVENT_PARSER_THREADS,
                    cdcConfig.getOrDefault(
                            DataSourceConfigKeys.EVENT_PARSER_THREADS,
                            DataSourceConfigKeys.EVENT_PARSER_THREADS_DEFAULT));
            dbzProps.setProperty(
                    DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY,
                    cdcConfig.getOrDefault(
                            DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY,
                            DataSourceConfigKeys.EVENT_PARSER_QUEUE_CAPACITY_DEFAULT));
            dbzProps.setProperty(
                    DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES,
                    cdcConfig.getOrDefault(
                            DataSourceConfigKeys.PARSE_ONLY_INCLUDED_TABLES, "false"));
        }
        // Do not override KEEP_ALIVE_INTERVAL_MS: connection liveness is independent from CDC
        // progress heartbeats.
        dbzProps.setProperty(
                EXCLUDE_HEARTBEAT_FROM_EVENT_COUNT,
                Boolean.toString(excludeHeartbeatFromEventCount()));
        dbzProps.setProperty(
                VECTOR_METADATA_USES_TAG_12,
                Boolean.toString(Boolean.TRUE.equals(vectorMetadataUsesTag12)));

        if (cdcConfig.containsKey(DataSourceConfigKeys.SSL_MODE)) {
            String normalized =
                    normalizeSslModeForMysql(cdcConfig.get(DataSourceConfigKeys.SSL_MODE));
            dbzProps.put("database.ssl.mode", normalized);
            // Flink CDC's forked MySqlConnection drops Debezium SSL props from the snapshot
            // JDBC URL, so mirror to Connector/J native names.
            jdbcProperteis.put("sslMode", normalized);
        }
        if (cdcConfig.containsKey(DataSourceConfigKeys.SSL_ROOTCERT)) {
            String fileName = cdcConfig.get(DataSourceConfigKeys.SSL_ROOTCERT);
            String truststorePath = SmallFileMgr.getPkcs12TruststorePath(fileName);
            LOG.info("Using SSL truststore file path: {}", truststorePath);
            dbzProps.put("database.ssl.truststore", truststorePath);
            dbzProps.put("database.ssl.truststore.password", SmallFileMgr.TRUSTSTORE_PASSWORD);
            jdbcProperteis.put("trustCertificateKeyStoreUrl", "file:" + truststorePath);
            // Connector/J defaults keystore type to JKS; we generate PKCS12.
            jdbcProperteis.put("trustCertificateKeyStoreType", "PKCS12");
            jdbcProperteis.put(
                    "trustCertificateKeyStorePassword", SmallFileMgr.TRUSTSTORE_PASSWORD);
        }

        // Keep genuinely ancient (<100) DATE/DATETIME years; MySQL already completes 2-digit years.
        dbzProps.setProperty("enable.time.adjuster", "false");
        // The converter is valid only when snapshot JDBC exposes YEAR values as numbers.
        if ("false"
                .equalsIgnoreCase(
                        jdbcProperteis.getProperty(PropertyKey.yearIsDateType.getKeyName()))) {
            dbzProps.setProperty("converters", "dorisYear");
            dbzProps.setProperty("dorisYear.type", MySqlYearConverter.class.getName());
        }

        configFactory.heartbeatInterval(Duration.ofMillis(DEBEZIUM_HEARTBEAT_INTERVAL_MS));

        configFactory.splitSize(
                Integer.parseInt(
                        cdcConfig.getOrDefault(
                                DataSourceConfigKeys.SNAPSHOT_SPLIT_SIZE,
                                DataSourceConfigKeys.SNAPSHOT_SPLIT_SIZE_DEFAULT)));

        // todo: Currently, only one split key is supported; future will require multiple split
        // keys.
        if (cdcConfig.containsKey(DataSourceConfigKeys.SNAPSHOT_SPLIT_KEY)) {
            String database = cdcConfig.get(DataSourceConfigKeys.DATABASE);
            String table = cdcConfig.get(DataSourceConfigKeys.TABLE);
            Preconditions.checkArgument(
                    database != null && !database.isEmpty() && table != null && !table.isEmpty(),
                    "When '%s' is set, both '%s' and '%s' must be configured (include_tables is not supported).",
                    DataSourceConfigKeys.SNAPSHOT_SPLIT_KEY,
                    DataSourceConfigKeys.DATABASE,
                    DataSourceConfigKeys.TABLE);
            ObjectPath objectPath = new ObjectPath(database, table);
            configFactory.chunkKeyColumn(
                    objectPath, cdcConfig.get(DataSourceConfigKeys.SNAPSHOT_SPLIT_KEY));
        }

        // FE injects "true" on TVF path; from-to leaves it absent → default false.
        configFactory.skipSnapshotBackfill(
                Boolean.parseBoolean(cdcConfig.get(DataSourceConfigKeys.SKIP_SNAPSHOT_BACKFILL)));

        MySqlSourceConfig sourceConfig = configFactory.createConfig(subtaskId);
        if (detectPolarDb && vectorMetadataUsesTag12 == null) {
            vectorMetadataUsesTag12 = isPolarDb(sourceConfig, jobId);
            if (vectorMetadataUsesTag12) {
                // Debezium copied the properties before detection; refresh only this first config.
                dbzProps.setProperty(VECTOR_METADATA_USES_TAG_12, "true");
                return configFactory.debeziumProperties(dbzProps).createConfig(subtaskId);
            }
        }
        return sourceConfig;
    }

    boolean isPolarDb(MySqlSourceConfig sourceConfig, String jobId) {
        try (MySqlConnection connection = DebeziumUtils.createMySqlConnection(sourceConfig)) {
            // shortcut: PolarDB uses tag 12 for VECTOR; revisit if its format changes.
            boolean polarDb =
                    connection.queryAndMap(
                            "SHOW VARIABLES LIKE 'polardb_version'", ResultSet::next);
            LOG.info(
                    "Using {} TABLE_MAP metadata format for job {}",
                    polarDb ? "PolarDB VECTOR tag 12" : "MySQL",
                    jobId);
            return polarDb;
        } catch (SQLException e) {
            throw new RuntimeException(
                    "Failed to detect TABLE_MAP metadata format for job " + jobId, e);
        }
    }

    private BinlogOffset initializeEffectiveOffset(
            MySqlSourceConfigFactory configFactory, BinlogOffset binlogOffset) {
        MySqlSourceConfig config = configFactory.createConfig(0);
        try (MySqlConnection connection = DebeziumUtils.createMySqlConnection(config)) {
            return BinlogOffsetUtils.initializeEffectiveOffset(binlogOffset, connection, config);
        } catch (SQLException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public Map<String, String> extractSnapshotStateOffset(Object splitState) {
        Preconditions.checkNotNull(splitState, "splitState is null");
        MySqlSnapshotSplitState snapshotState = (MySqlSnapshotSplitState) splitState;
        BinlogOffset highWatermark = snapshotState.getHighWatermark();
        return new HashMap<>(highWatermark.getOffset());
    }

    @Override
    public boolean isSnapshotFinished() {
        if (snapshotReaderContexts.isEmpty()) {
            return true;
        }
        for (SnapshotReaderContext<MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                context : snapshotReaderContexts) {
            if (context.getSplitState().getHighWatermark() == null) {
                return false;
            }
        }
        return true;
    }

    private void refreshCompletedSplits() {
        for (SnapshotReaderContext<MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                context : snapshotReaderContexts) {
            if (context.getSplitState().getHighWatermark() != null) {
                completedSplitIds.add(context.getSplit().splitId());
            }
        }
    }

    @Override
    public Map<String, String> extractBinlogStateOffset(Object splitState) {
        Preconditions.checkNotNull(splitState, "splitState is null");
        MySqlSplitState mysqlSplitState = (MySqlSplitState) splitState;
        BinlogOffset startingOffset = mysqlSplitState.asBinlogSplitState().getStartingOffset();
        return new HashMap<>(startingOffset.getOffset());
    }

    @Override
    public Map<String, String> extractBinlogOffset(SourceSplit split) {
        Preconditions.checkNotNull(split, "split is null");
        MySqlSplit mysqlSplit = (MySqlSplit) split;
        Map<String, String> offsetRes =
                new HashMap<>(mysqlSplit.asBinlogSplit().getStartingOffset().getOffset());
        return offsetRes;
    }

    @Override
    public boolean isBinlogSplit(SourceSplit split) {
        Preconditions.checkNotNull(split, "split is null");
        MySqlSplit mysqlSplit = (MySqlSplit) split;
        return mysqlSplit.isBinlogSplit();
    }

    @Override
    public boolean isSnapshotSplit(SourceSplit split) {
        Preconditions.checkNotNull(split, "split is null");
        MySqlSplit mysqlSplit = (MySqlSplit) split;
        return mysqlSplit.isSnapshotSplit();
    }

    @Override
    public synchronized void finishSplitRecords() {
        shutdownSnapshotPollExecutor();
        // Cancel any active poll operations
        if (activePollFutures != null) {
            activePollFutures.forEach(f -> f.cancel(true));
            activePollFutures.clear();
            activePollFutures = null;
        }
        completedSplitIds.clear();

        // Clean up snapshot readers
        if (!snapshotReaderContexts.isEmpty()) {
            LOG.info("Closing {} snapshot readers", snapshotReaderContexts.size());
            for (SnapshotReaderContext<
                            MySqlSnapshotSplit, SnapshotSplitReader, MySqlSnapshotSplitState>
                    context : snapshotReaderContexts) {
                if (context.getReader() != null) {
                    context.getReader().close();
                }
            }
            snapshotReaderContexts.clear();
        }

        // Clean up binlog reader
        if (binlogReader != null) {
            LOG.info("Closing binlog reader");
            binlogReader.close();
            binlogReader = null;
            binlogSplit = null;
            binlogSplitState = null;
        }
    }

    @Override
    public FetchEndOffsetResult fetchEndOffset(FetchEndOffsetRequest request) {
        // Use the default startup mode only for this lookup to avoid resolving a start position.
        Map<String, String> config = new HashMap<>(request.getConfig());
        config.put(DataSourceConfigKeys.OFFSET, DataSourceConfigKeys.OFFSET_INITIAL);
        MySqlSourceConfig sourceConfig = generateMySqlConfig(config, request.getJobId(), 0);
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
            Map<String, String> endOffset = DebeziumUtils.currentBinlogOffset(jdbc).getOffset();
            long lagBytes;
            try {
                lagBytes = calculateLagBytes(request, endOffset, jdbc);
            } catch (Exception exception) {
                lagBytes = -1;
                LOG.warn(
                        "Failed to calculate source log lag for job {}",
                        request.getJobId(),
                        exception);
            }
            LOG.info(
                    "Fetched end offset for job {}, file={}, pos={}, lagBytes={}",
                    request.getJobId(),
                    endOffset.get(BinlogOffset.BINLOG_FILENAME_OFFSET_KEY),
                    endOffset.get(BinlogOffset.BINLOG_POSITION_OFFSET_KEY),
                    lagBytes);
            return new FetchEndOffsetResult(endOffset, lagBytes);
        } catch (SQLException exception) {
            throw new RuntimeException(exception);
        }
    }

    private long calculateLagBytes(
            FetchEndOffsetRequest request, Map<String, String> endOffset, MySqlConnection jdbc)
            throws SQLException {
        if (MapUtils.isEmpty(request.getReferenceOffset())) {
            return -1;
        }
        try (Statement statement = jdbc.connection().createStatement();
                ResultSet resultSet = statement.executeQuery("SHOW BINARY LOGS")) {
            List<MySqlBinlogLagCalculator.BinlogFile> binlogFiles = new ArrayList<>();
            while (resultSet.next()) {
                binlogFiles.add(
                        new MySqlBinlogLagCalculator.BinlogFile(
                                resultSet.getString(1), resultSet.getLong(2)));
            }
            String referenceFile = request.getReferenceOffset().get("file");
            String endFile = endOffset.get("file");
            if (referenceFile != null && endFile != null) {
                boolean referenceFileExists =
                        binlogFiles.stream().anyMatch(file -> file.name().equals(referenceFile));
                boolean endFileExists =
                        binlogFiles.stream().anyMatch(file -> file.name().equals(endFile));
                if (!referenceFileExists || !endFileExists) {
                    LOG.warn(
                            "Cannot calculate source log lag because a binlog file is unavailable,"
                                    + " jobId={}, referenceFile={} (available={}),"
                                    + " endFile={} (available={})",
                            request.getJobId(),
                            referenceFile,
                            referenceFileExists,
                            endFile,
                            endFileExists);
                    return -1;
                }
            }
            return MySqlBinlogLagCalculator.calculate(
                    request.getReferenceOffset(), endOffset, binlogFiles);
        }
    }

    @Override
    public int compareOffset(CompareOffsetRequest compareOffsetRequest) {
        Map<String, String> offsetFirst = compareOffsetRequest.getOffsetFirst();
        Map<String, String> offsetSecond = compareOffsetRequest.getOffsetSecond();
        // make server id is equals
        String serverId1 = offsetFirst.get("server_id");
        String serverId2 = offsetSecond.get("server_id");
        if (serverId1 == null && serverId2 != null) {
            offsetFirst.put("server_id", serverId2);
        }
        if (serverId2 == null && serverId1 != null) {
            offsetSecond.put("server_id", serverId1);
        }

        BinlogOffset binlogOffset1 = new BinlogOffset(offsetFirst);
        BinlogOffset binlogOffset2 = new BinlogOffset(offsetSecond);
        return binlogOffset1.compareTo(binlogOffset2);
    }

    private TableChanges.TableChange getTableSchema(TableId tableId, JobBaseConfig config) {
        Map<TableId, TableChanges.TableChange> schemas = getTableSchemas(config);
        TableChanges.TableChange tableChange = schemas.get(tableId);
        if (tableChange == null) {
            // Preserve the retained tables' offset-aligned schemas when adding a missing table.
            MySqlSourceConfig sourceConfig = getSourceConfig(config);
            try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
                MySqlSchema schema =
                        new MySqlSchema(sourceConfig, DebeziumUtils.isTableIdCaseSensitive(jdbc));
                MySqlPartition partition =
                        new MySqlPartition(sourceConfig.getMySqlConnectorConfig().getLogicalName());
                tableChange = schema.getTableSchema(partition, jdbc, tableId);
                schemas.put(tableId, tableChange);
                schemaReportRequired = true;
            } catch (Exception e) {
                throw new RuntimeException("Failed to resolve table schema for " + tableId, e);
            }
        }
        return tableChange;
    }

    private Map<TableId, TableChanges.TableChange> getTableSchemas(JobBaseConfig config) {
        Map<TableId, TableChanges.TableChange> schemas = this.getTableSchemas();
        if (schemas == null) {
            schemas = discoverTableSchemas(config);
            this.setTableSchemas(schemas);
        }
        return schemas;
    }

    @Override
    protected Class<?> probeSplitKeyClass(
            TableId tableId, Column splitColumn, JobBaseConfig jobConfig) {
        MySqlSourceConfig sourceConfig = getSourceConfig(jobConfig);
        String sql =
                String.format(
                        "SELECT %s FROM %s WHERE 1=0",
                        StatementUtils.quote(splitColumn.name()), StatementUtils.quote(tableId));
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig);
                Statement st = jdbc.connection().createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            return Class.forName(rs.getMetaData().getColumnClassName(1));
        } catch (Exception e) {
            throw new RuntimeException(
                    "Probe split key class failed for " + tableId + "." + splitColumn.name(), e);
        }
    }

    private Map<TableId, TableChanges.TableChange> discoverTableSchemas(JobBaseConfig config) {
        MySqlSourceConfig sourceConfig = getSourceConfig(config);
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
            MySqlPartition partition =
                    new MySqlPartition(sourceConfig.getMySqlConnectorConfig().getLogicalName());
            return TableDiscoveryUtils.discoverSchemaForCapturedTables(
                    partition, sourceConfig, jdbc);
        } catch (SQLException ex) {
            throw new RuntimeException(ex);
        }
    }

    @Override
    public synchronized void close(JobBaseConfig jobConfig) {
        LOG.info("Close source reader for job {}", jobConfig.getJobId());
        finishSplitRecords();
        shutdownSnapshotPollExecutor();
        if (tableSchemas != null) {
            tableSchemas.clear();
            tableSchemas = null;
        }
    }

    @Override
    protected void shutdownSnapshotPollExecutor() {
        if (snapshotPollExecutor != null) {
            snapshotPollExecutor.shutdownNow();
            snapshotPollExecutor = null;
        }
    }

    @Override
    public DeserializeResult deserialize(Map<String, String> config, SourceRecord element)
            throws IOException {
        return serializer.deserialize(config, element);
    }

    /** Map Doris ssl_mode (PG-style) to Debezium MySQL's underscore spelling. */
    static String normalizeSslModeForMysql(String sslMode) {
        if (sslMode == null) {
            throw new IllegalArgumentException("ssl_mode must not be null");
        }
        switch (sslMode) {
            case DataSourceConfigKeys.SSL_MODE_DISABLE:
                return MySqlConnectorConfig.SecureConnectionMode.DISABLED.getValue();
            case DataSourceConfigKeys.SSL_MODE_REQUIRE:
                return MySqlConnectorConfig.SecureConnectionMode.REQUIRED.getValue();
            case DataSourceConfigKeys.SSL_MODE_VERIFY_CA:
                return MySqlConnectorConfig.SecureConnectionMode.VERIFY_CA.getValue();
            default:
                throw new IllegalArgumentException(
                        "Unsupported ssl_mode for MySQL: '"
                                + sslMode
                                + "'. Allowed: "
                                + String.join(
                                        ", ",
                                        DataSourceConfigKeys.SSL_MODE_DISABLE,
                                        DataSourceConfigKeys.SSL_MODE_REQUIRE,
                                        DataSourceConfigKeys.SSL_MODE_VERIFY_CA));
        }
    }

    /**
     * Filtered record iterator that only returns data change records, filtering out watermark,
     * heartbeat and other events. This is a private static inner class that encapsulates record
     * filtering logic, making the main method cleaner.
     */
    private static class FilteredRecordIterator implements Iterator<SourceRecord> {
        private final Iterator<SourceRecord> sourceIterator;
        private final MySqlSplitState splitState;
        private SourceRecord nextRecord;

        FilteredRecordIterator(SplitRecords currentSplitRecords, MySqlSplitState splitState) {
            this.sourceIterator =
                    currentSplitRecords != null && !currentSplitRecords.isEmpty()
                            ? currentSplitRecords.getIterator()
                            : null;
            this.splitState = splitState;
        }

        @Override
        public boolean hasNext() {
            if (sourceIterator == null) {
                return false;
            }
            if (nextRecord != null) {
                return true;
            }

            while (sourceIterator.hasNext()) {
                SourceRecord element = sourceIterator.next();
                if (RecordUtils.isWatermarkEvent(element)) {
                    BinlogOffset watermark = RecordUtils.getWatermark(element);
                    if (RecordUtils.isHighWatermarkEvent(element)
                            && splitState.isSnapshotSplitState()) {
                        splitState.asSnapshotSplitState().setHighWatermark(watermark);
                    }
                } else if (RecordUtils.isHeartbeatEvent(element)) {
                    LOG.debug("Receive heartbeat event: {}", element);
                    if (splitState.isBinlogSplitState()) {
                        BinlogOffset position = RecordUtils.getBinlogPosition(element);
                        splitState.asBinlogSplitState().setStartingOffset(position);
                    }
                    nextRecord = element;
                    return true;
                } else if (RecordUtils.isSchemaChangeEvent(element)) {
                    if (splitState.isBinlogSplitState()) {
                        BinlogOffset position = RecordUtils.getBinlogPosition(element);
                        splitState.asBinlogSplitState().setStartingOffset(position);
                    }
                    nextRecord = element;
                    return true;
                } else if (RecordUtils.isDataChangeRecord(element)) {
                    if (splitState.isBinlogSplitState()) {
                        BinlogOffset position = RecordUtils.getBinlogPosition(element);
                        splitState.asBinlogSplitState().setStartingOffset(position);
                    }
                    nextRecord = element;
                    return true;
                } else {
                    LOG.debug("Ignore event: {}", element);
                }
            }
            return false;
        }

        @Override
        public SourceRecord next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            SourceRecord record = nextRecord;
            nextRecord = null;
            return record;
        }
    }
}
