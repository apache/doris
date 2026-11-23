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

package org.apache.doris.cdcclient.service;

import org.apache.doris.cdcclient.common.CdcResourceManager.ReaderGroup;
import org.apache.doris.cdcclient.common.Constants;
import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.common.ReaderBatch;
import org.apache.doris.cdcclient.common.ReaderQuotaUnavailableException;
import org.apache.doris.cdcclient.exception.CommonException;
import org.apache.doris.cdcclient.exception.StreamException;
import org.apache.doris.cdcclient.model.response.RecordWithMeta;
import org.apache.doris.cdcclient.sink.DorisBatchStreamLoad;
import org.apache.doris.cdcclient.source.deserialize.DeserializeResult;
import org.apache.doris.cdcclient.source.reader.SourceReader;
import org.apache.doris.cdcclient.source.reader.SplitReadResult;
import org.apache.doris.cdcclient.utils.ConfigUtil;
import org.apache.doris.cdcclient.utils.SchemaChangeManager;
import org.apache.doris.job.cdc.DataSourceConfigKeys;
import org.apache.doris.job.cdc.StreamingTaskStatus;
import org.apache.doris.job.cdc.request.CompareOffsetRequest;
import org.apache.doris.job.cdc.request.FetchRecordRequest;
import org.apache.doris.job.cdc.request.TaskFailureRequest;
import org.apache.doris.job.cdc.request.WriteRecordRequest;
import org.apache.doris.job.cdc.split.BinlogSplit;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

import static org.apache.flink.cdc.connectors.base.utils.SourceRecordUtils.SCHEMA_HEARTBEAT_EVENT_KEY_NAME;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Preconditions;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import io.debezium.data.Envelope;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

/** Pipeline coordinator. */
@Component
public class PipelineCoordinator {
    private static final Logger LOG = LoggerFactory.getLogger(PipelineCoordinator.class);
    private static final String SPLIT_ID = "splitId";
    private static final String SCHEMA_CHANGE_RECOVERY_HINT =
            "Review and adjust the target schema as needed. "
                    + "RESUME confirms acceptance of unsupported changes for this recovery round.";
    // jobId
    private final Map<String, DorisBatchStreamLoad> batchStreamLoadMap = new ConcurrentHashMap<>();
    // taskId -> list of split offsets (accumulates all splits processed in one task)
    private final Map<String, List<Map<String, String>>> taskOffsetCache =
            new ConcurrentHashMap<>();
    // taskId -> writeFailReason, bounded so old entries are evicted instead of accumulating
    // unbounded
    private final Cache<String, String> taskErrorMaps =
            CacheBuilder.newBuilder().maximumSize(1000).build();
    private final Map<String, AtomicLong> taskProgressMap = new ConcurrentHashMap<>();
    private final CdcTaskScheduler taskScheduler;
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private final byte[] LINE_DELIMITER = "\n".getBytes(StandardCharsets.UTF_8);

    public PipelineCoordinator(
            @Value("${pipeline.max-concurrent-tasks:10}") int maxConcurrentTasks) {
        this.taskScheduler =
                new CdcTaskScheduler(
                        Env.getCurrentEnv().getCdcResourceManager(), maxConcurrentTasks);
    }

    /** return data for http_file_reader */
    public StreamingResponseBody fetchRecordStream(FetchRecordRequest fetchReq) throws Exception {
        SourceReader sourceReader;
        try {
            LOG.info(
                    "Fetch record request with meta {}, jobId={}, taskId={}",
                    fetchReq.getMeta(),
                    fetchReq.getJobId(),
                    fetchReq.getTaskId());
            // TVF doesn't have meta value; meta need to be extracted from the offset.
            if (fetchReq.getTaskId() == null && fetchReq.getMeta() == null) {
                Map<String, Object> meta = generateMeta(fetchReq.getConfig());
                fetchReq.setMeta(meta);
                LOG.info("Generated meta for job {}: {}", fetchReq.getJobId(), meta);
            }

            if (ConfigUtil.isJobDrivenTvf(fetchReq.getJobId())) {
                Preconditions.checkArgument(
                        StringUtils.isNotBlank(fetchReq.getTaskId()),
                        "taskId is required for job TVF");
                ReaderGroup group =
                        SourceReader.isBinlogSplitMeta(fetchReq.getMeta())
                                ? ReaderGroup.JOB_INCREMENTAL
                                : ReaderGroup.JOB_SNAPSHOT;
                return outputStream -> streamJobTvf(fetchReq, group, outputStream);
            }
            sourceReader = Env.getCurrentEnv().getReader(fetchReq, true);
        } catch (Exception ex) {
            throw new CommonException(ex);
        }

        SplitReadResult readResult;
        try {
            readResult = prepareTvfReader(fetchReq, sourceReader, () -> false);
        } catch (ReaderQuotaUnavailableException ex) {
            throw new CommonException(ex.getMessage(), ex);
        }

        return outputStream ->
                streamTvfRecords(sourceReader, fetchReq, readResult, outputStream, () -> false);
    }

    private void streamJobTvf(
            FetchRecordRequest request, ReaderGroup group, OutputStream outputStream) {
        String taskId = request.getTaskId();
        CompletableFuture<Void> result;
        try {
            result =
                    taskScheduler.submitStream(
                            request.getJobId(),
                            taskId,
                            group,
                            () -> {
                                BooleanSupplier cancelled =
                                        taskScheduler.getCancellationSignal(taskId);
                                SourceReader reader =
                                        Env.getCurrentEnv().getReaderAndClaim(request, taskId);
                                SplitReadResult readResult =
                                        prepareTvfReader(request, reader, cancelled);
                                taskScheduler.onReaderPrepared(taskId);
                                streamTvfRecords(
                                        reader, request, readResult, outputStream, cancelled);
                            });
        } catch (RejectedExecutionException ex) {
            throw new CommonException(ex.getMessage(), ex);
        }

        try {
            result.get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new StreamException(ex);
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof CommonException beforeStreaming) {
                throw beforeStreaming;
            }
            if (ex.getCause() instanceof StreamException streamFailure) {
                throw streamFailure;
            }
            throw new StreamException(ex.getCause());
        } catch (CancellationException ex) {
            throw new StreamException(ex);
        } finally {
            // Spring MVC interrupts this callback on an async request timeout or error.
            taskScheduler.cancelStream(taskId, result);
        }
    }

    private SplitReadResult prepareTvfReader(
            FetchRecordRequest request, SourceReader sourceReader, BooleanSupplier cancelled) {
        try {
            checkTvfReadActive(request, cancelled);
            return sourceReader.prepareAndSubmitSplit(request);
        } catch (Exception ex) {
            try {
                closeTvfReader(request, sourceReader);
            } catch (Exception cleanupEx) {
                ex.addSuppressed(cleanupEx);
                throw new CommonException(ex);
            }
            if (ex instanceof ReaderQuotaUnavailableException unavailable) {
                throw unavailable;
            }
            throw new CommonException(ex);
        }
    }

    private void streamTvfRecords(
            SourceReader sourceReader,
            FetchRecordRequest request,
            SplitReadResult readResult,
            OutputStream outputStream,
            BooleanSupplier cancelled) {
        try {
            buildStreamRecords(sourceReader, request, readResult, outputStream, cancelled);
        } catch (Exception ex) {
            LOG.error(
                    "Failed fetch record, jobId={}, taskId={}",
                    request.getJobId(),
                    request.getTaskId(),
                    ex);
            throw new StreamException(ex);
        } finally {
            closeTvfReader(request, sourceReader);
        }
    }

    private void closeTvfReader(FetchRecordRequest request, SourceReader sourceReader) {
        Env env = Env.getCurrentEnv();
        if (ConfigUtil.isJobDrivenTvf(request.getJobId())) {
            env.detachReaderIfOwner(request.getJobId(), request.getTaskId());
            // Release only this request's instance and keep the PG slot for the next task.
            sourceReader.release(request);
        } else {
            try {
                sourceReader.close(request);
            } finally {
                env.close(request.getJobId());
            }
        }
    }

    private void buildStreamRecords(
            SourceReader sourceReader,
            FetchRecordRequest fetchRecord,
            SplitReadResult readResult,
            OutputStream rawOutputStream,
            BooleanSupplier cancelled)
            throws Exception {
        SourceSplit split = readResult.getSplit();
        boolean isSnapshotSplit = sourceReader.isSnapshotSplit(split);
        int rowCount = 0;
        int heartbeatCount = 0;
        BufferedOutputStream bos = new BufferedOutputStream(rawOutputStream);
        boolean hasReceivedData = false;
        boolean lastMessageIsHeartbeat = false;
        long startTime = System.currentTimeMillis();
        try {
            boolean shouldStop = false;
            LOG.info(
                    "Start polling records for jobId={} taskId={}, isSnapshotSplit={}",
                    fetchRecord.getJobId(),
                    fetchRecord.getTaskId(),
                    isSnapshotSplit);
            while (!shouldStop) {
                checkTvfReadActive(fetchRecord, cancelled);
                try (ReaderBatch<SourceRecord> recordIterator = sourceReader.pollRecords()) {
                    if (!recordIterator.hasNext()) {
                        Thread.sleep(100);
                        long elapsedTime = System.currentTimeMillis() - startTime;
                        boolean timeoutReached =
                                elapsedTime > Constants.POLL_SPLIT_RECORDS_TIMEOUTS;
                        if (shouldStop(
                                sourceReader,
                                isSnapshotSplit,
                                hasReceivedData,
                                lastMessageIsHeartbeat,
                                elapsedTime,
                                Constants.POLL_SPLIT_RECORDS_TIMEOUTS,
                                timeoutReached)) {
                            break;
                        }
                        continue;
                    }
                    while (recordIterator.hasNext()) {
                        SourceRecord element = recordIterator.next();
                        if (isHeartbeatEvent(element)) {
                            heartbeatCount++;
                            if (!isSnapshotSplit) {
                                lastMessageIsHeartbeat = true;
                            }
                            long elapsedTime = System.currentTimeMillis() - startTime;
                            boolean timeoutReached =
                                    elapsedTime > Constants.POLL_SPLIT_RECORDS_TIMEOUTS;
                            if (!isSnapshotSplit && timeoutReached) {
                                shouldStop = true;
                                break;
                            }
                            // Heartbeat before timeout: skip and keep reading.
                            continue;
                        }
                        DeserializeResult result =
                                sourceReader.deserialize(fetchRecord.getConfig(), element);
                        if (!CollectionUtils.isEmpty(result.getRecords())) {
                            for (String record : result.getRecords()) {
                                bos.write(record.getBytes(StandardCharsets.UTF_8));
                                bos.write(LINE_DELIMITER);
                            }
                            rowCount += result.getRecords().size();
                            hasReceivedData = true;
                            lastMessageIsHeartbeat = false;
                        }
                    }
                }
            }
            LOG.info(
                    "Fetched {} records and {} heartbeats in {} ms for jobId={} taskId={}",
                    rowCount,
                    heartbeatCount,
                    System.currentTimeMillis() - startTime,
                    fetchRecord.getJobId(),
                    fetchRecord.getTaskId());
            // force flush buffer
            bos.flush();
        } finally {
            // Commit offset and cleanup
            sourceReader.commitSourceOffset(fetchRecord.getJobId(), readResult.getSplit());
            sourceReader.finishSplitRecords();
        }

        List<Map<String, String>> offsetMeta = extractOffsetMeta(sourceReader, readResult);
        if (isSnapshotSplit
                && "1"
                        .equals(
                                fetchRecord
                                        .getMeta()
                                        .get(DataSourceConfigKeys.COMPACT_SNAPSHOT_OFFSET))) {
            Preconditions.checkState(
                    Boolean.parseBoolean(
                            fetchRecord
                                    .getConfig()
                                    .get(DataSourceConfigKeys.SKIP_SNAPSHOT_BACKFILL)),
                    "Compact progress requires skipped snapshot backfill");
            putMinimumWatermarkFirst(sourceReader, offsetMeta);
        }
        checkTvfReadActive(fetchRecord, cancelled);
        if (StringUtils.isNotEmpty(fetchRecord.getTaskId())) {
            taskOffsetCache.put(fetchRecord.getTaskId(), offsetMeta);
        }
    }

    private void checkTvfReadActive(FetchRecordRequest request, BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            throw new CancellationException("TVF read cancelled for task " + request.getTaskId());
        }
        if (ConfigUtil.isJobDrivenTvf(request.getJobId())
                && !Env.getCurrentEnv().isOwner(request.getJobId(), request.getTaskId())) {
            throw new IllegalStateException(
                    String.format(
                            "TVF reader released or replaced for job %s task %s",
                            request.getJobId(), request.getTaskId()));
        }
    }

    /**
     * Generate split meta from request.offset. This only applies to TVF, so initial is not
     * supported because initial requires a job to obtain split information.
     */
    private Map<String, Object> generateMeta(Map<String, String> cdcConfig)
            throws JsonProcessingException {
        Map<String, Object> meta = new HashMap<>();
        String offset = cdcConfig.get(DataSourceConfigKeys.OFFSET);
        if (DataSourceConfigKeys.OFFSET_LATEST.equalsIgnoreCase(offset)
                || DataSourceConfigKeys.OFFSET_EARLIEST.equalsIgnoreCase(offset)) {
            meta.put(SPLIT_ID, BinlogSplit.BINLOG_SPLIT_ID);
        } else if (ConfigUtil.isJson(offset)) {
            Map<String, String> startOffset =
                    objectMapper.readValue(offset, new TypeReference<>() {});
            meta.put(SPLIT_ID, BinlogSplit.BINLOG_SPLIT_ID);
            meta.put("startingOffset", startOffset);
        } else {
            throw new RuntimeException("Unsupported offset: " + offset);
        }
        return meta;
    }

    /** pull data from api for test */
    public RecordWithMeta fetchRecords(FetchRecordRequest fetchRecordRequest) throws Exception {
        SourceReader sourceReader =
                Env.getCurrentEnv()
                        .getReader(
                                fetchRecordRequest,
                                !ConfigUtil.isJobDrivenTvf(fetchRecordRequest.getJobId()));
        SplitReadResult readResult = sourceReader.prepareAndSubmitSplit(fetchRecordRequest);
        return buildRecordResponse(sourceReader, fetchRecordRequest, readResult);
    }

    /**
     * Build RecordWithMeta response
     *
     * <p>This method polls records until: 1. Data is received AND heartbeat is received (normal
     * case) 2. Timeout is reached (with heartbeat wait protection)
     */
    private RecordWithMeta buildRecordResponse(
            SourceReader sourceReader, FetchRecordRequest fetchRecord, SplitReadResult readResult)
            throws Exception {
        RecordWithMeta recordResponse = new RecordWithMeta();
        try {
            boolean isSnapshotSplit = sourceReader.isSnapshotSplit(readResult.getSplit());
            long startTime = System.currentTimeMillis();
            boolean shouldStop = false;
            boolean hasReceivedData = false;
            boolean lastMessageIsHeartbeat = false;
            int heartbeatCount = 0;
            int recordCount = 0;
            LOG.info(
                    "Start fetching records for jobId={}, isSnapshotSplit={}",
                    fetchRecord.getJobId(),
                    isSnapshotSplit);
            while (!shouldStop) {
                try (ReaderBatch<SourceRecord> recordIterator = sourceReader.pollRecords()) {

                    if (!recordIterator.hasNext()) {
                        Thread.sleep(100);

                        // Check if should stop
                        long elapsedTime = System.currentTimeMillis() - startTime;
                        boolean timeoutReached =
                                elapsedTime > Constants.POLL_SPLIT_RECORDS_TIMEOUTS;

                        if (shouldStop(
                                sourceReader,
                                isSnapshotSplit,
                                hasReceivedData,
                                lastMessageIsHeartbeat,
                                elapsedTime,
                                Constants.POLL_SPLIT_RECORDS_TIMEOUTS,
                                timeoutReached)) {
                            break;
                        }
                        continue;
                    }

                    while (recordIterator.hasNext()) {
                        SourceRecord element = recordIterator.next();

                        // Check if this is a heartbeat message
                        if (isHeartbeatEvent(element)) {
                            heartbeatCount++;

                            // Mark last message as heartbeat
                            if (!isSnapshotSplit) {
                                lastMessageIsHeartbeat = true;
                            }

                            // If already have data or timeout, stop when heartbeat received
                            long elapsedTime = System.currentTimeMillis() - startTime;
                            boolean timeoutReached =
                                    elapsedTime > Constants.POLL_SPLIT_RECORDS_TIMEOUTS;

                            if (hasReceivedData || timeoutReached) {
                                LOG.info(
                                        "Heartbeat received after {} data records, stopping",
                                        recordResponse.getRecords().size());
                                shouldStop = true;
                                break;
                            }
                            // Skip heartbeat messages if we haven't received data yet
                            continue;
                        }

                        // Process data messages
                        DeserializeResult result =
                                sourceReader.deserialize(fetchRecord.getConfig(), element);
                        if (result.getType() == DeserializeResult.Type.DML
                                && !CollectionUtils.isEmpty(result.getRecords())) {
                            recordCount++;
                            recordResponse.getRecords().addAll(result.getRecords());
                            hasReceivedData = true;
                            lastMessageIsHeartbeat = false;
                        }
                    }
                }
            }
            LOG.info(
                    "Fetched {} records and {} heartbeats in {} ms for jobId={}",
                    recordCount,
                    heartbeatCount,
                    System.currentTimeMillis() - startTime,
                    fetchRecord.getJobId());
        } finally {
            // Debug fetch path is out of reuse scope: finish the reader each round.
            cleanupReaderResources(sourceReader, fetchRecord.getJobId(), readResult, false);
        }

        // Extract and set offset metadata
        List<Map<String, String>> offsetMeta = extractOffsetMeta(sourceReader, readResult);
        recordResponse.setMeta(offsetMeta);

        return recordResponse;
    }

    public CompletableFuture<Void> writeRecordsAsync(WriteRecordRequest writeRecordRequest) {
        Preconditions.checkNotNull(writeRecordRequest.getToken(), "token must not be null");
        Preconditions.checkNotNull(writeRecordRequest.getTaskId(), "taskId must not be null");
        Preconditions.checkNotNull(writeRecordRequest.getTargetDb(), "targetDb must not be null");
        ReaderGroup group =
                SourceReader.isBinlogSplitMeta(writeRecordRequest.getMeta())
                        ? ReaderGroup.JOB_INCREMENTAL
                        : ReaderGroup.JOB_SNAPSHOT;
        return taskScheduler.submit(
                writeRecordRequest.getJobId(),
                writeRecordRequest.getTaskId(),
                group,
                () -> {
                    try {
                        LOG.info(
                                "Start processing async write record, jobId={} taskId={}",
                                writeRecordRequest.getJobId(),
                                writeRecordRequest.getTaskId());
                        writeRecords(writeRecordRequest);
                        LOG.info(
                                "Successfully processed async write record, jobId={} taskId={}",
                                writeRecordRequest.getJobId(),
                                writeRecordRequest.getTaskId());
                    } catch (ReaderQuotaUnavailableException waiting) {
                        throw waiting;
                    } catch (Exception ex) {
                        closeTaskStreamLoad(
                                writeRecordRequest.getJobId(), writeRecordRequest.getTaskId());
                        String rootCauseMessage = ExceptionUtils.getRootCauseMessage(ex);
                        taskErrorMaps.put(writeRecordRequest.getTaskId(), rootCauseMessage);
                        taskProgressMap.remove(writeRecordRequest.getTaskId());
                        DorisBatchStreamLoad.reportTaskFailure(
                                writeRecordRequest.getFrontendAddress(),
                                writeRecordRequest.getToken(),
                                writeRecordRequest.getJobId(),
                                writeRecordRequest.getTaskId(),
                                rootCauseMessage);
                        LOG.error(
                                "Failed to process async write record, jobId={} taskId={}",
                                writeRecordRequest.getJobId(),
                                writeRecordRequest.getTaskId(),
                                ex);
                    }
                });
    }

    /**
     * Read data from SourceReader and write it to Doris, while returning meta information.
     *
     * <p>Snapshot split: Returns immediately after reading; otherwise, returns after the
     * maxInterval.
     *
     * <p>Binlog split: Fetches data at the maxInterval. Returns immediately if no data is found; if
     * found, checks if the last record is a heartbeat record. If it is, returns immediately;
     * otherwise, fetches again until the heartbeat deadline.
     *
     * <p>Heartbeat events will carry the latest offset.
     */
    public void writeRecords(WriteRecordRequest writeRecordRequest) throws Exception {
        BooleanSupplier cancelled =
                taskScheduler.getCancellationSignal(writeRecordRequest.getTaskId());
        Preconditions.checkArgument(
                StringUtils.isNotBlank(writeRecordRequest.getDorisUser()),
                "Missing dorisUser; FE must send the Doris job creator's user name");
        // Extract connection parameters up front for use throughout this method
        String feAddr = writeRecordRequest.getFrontendAddress();
        String targetDb = writeRecordRequest.getTargetDb();
        String token = writeRecordRequest.getToken();

        // Enrich the source config with the Doris target DB so the deserializer can build
        // DDL referencing the correct Doris database, not the upstream source database.
        Map<String, String> deserializeContext = new HashMap<>(writeRecordRequest.getConfig());
        deserializeContext.put(Constants.DORIS_TARGET_DB, targetDb);

        // Pre-parse source->target table name mappings once for this request
        Map<String, String> targetTableMappings =
                ConfigUtil.parseAllTargetTableMappings(writeRecordRequest.getConfig());

        // Get-or-create the reader and claim ownership atomically, so a concurrent stale
        // releaseReader RPC cannot stop the reader this task is about to use.
        SourceReader sourceReader =
                Env.getCurrentEnv()
                        .getReaderAndClaim(writeRecordRequest, writeRecordRequest.getTaskId());
        if (cancelled.getAsBoolean()) {
            Env.getCurrentEnv()
                    .detachReaderIfOwner(
                            writeRecordRequest.getJobId(), writeRecordRequest.getTaskId());
            sourceReader.release(writeRecordRequest);
            return;
        }
        DorisBatchStreamLoad batchStreamLoad = null;
        long scannedRows = 0L;
        int heartbeatCount = 0;
        int ddlCount = 0;
        SplitReadResult readResult = null;
        boolean hasSchemaChanges = false;
        boolean isSnapshotSplit = false;
        boolean stillOwner = false;
        try {
            // 1. submit split async
            readResult = sourceReader.prepareAndSubmitSplit(writeRecordRequest);
            taskScheduler.onReaderPrepared(writeRecordRequest.getTaskId());
            synchronized (this) {
                if (cancelled.getAsBoolean()
                        || !Env.getCurrentEnv()
                                .isOwner(
                                        writeRecordRequest.getJobId(),
                                        writeRecordRequest.getTaskId())) {
                    LOG.info(
                            "Skip writer acquisition for job {} task {}: reader released or taken over",
                            writeRecordRequest.getJobId(),
                            writeRecordRequest.getTaskId());
                    return;
                }
                batchStreamLoad = getOrCreateBatchStreamLoad(writeRecordRequest);
            }

            isSnapshotSplit = sourceReader.isSnapshotSplit(readResult.getSplit());
            long startTime = System.currentTimeMillis();
            long streamingStartTime = -1;
            long maxIntervalMillis = writeRecordRequest.getMaxInterval() * 1000;
            // Half the FE task timeout; exit setup phase before FE force-kills. 0 disables.
            long searchTimeoutMs = writeRecordRequest.getTaskTimeoutMs() / 2;
            boolean shouldStop = false;
            boolean lastMessageIsHeartbeat = false;

            LOG.info(
                    "Start polling records for jobId={} taskId={}, isSnapshotSplit={}, maxIntervalMillis={}",
                    writeRecordRequest.getJobId(),
                    writeRecordRequest.getTaskId(),
                    isSnapshotSplit,
                    maxIntervalMillis);

            // 2. poll record
            while (!shouldStop) {
                if (cancelled.getAsBoolean()
                        || !Env.getCurrentEnv()
                                .isOwner(
                                        writeRecordRequest.getJobId(),
                                        writeRecordRequest.getTaskId())) {
                    LOG.info(
                            "Skip polling for job {} task {}: reader released or taken over",
                            writeRecordRequest.getJobId(),
                            writeRecordRequest.getTaskId());
                    return;
                }
                // Active poll keeps the reader alive so the reaper won't reclaim it mid-task.
                Env.getCurrentEnv().keepAlive(writeRecordRequest.getJobId());
                try (ReaderBatch<SourceRecord> recordIterator = sourceReader.pollRecords()) {

                    if (!recordIterator.hasNext()) {
                        Thread.sleep(100);

                        // Stream-split setup stuck (WAL search / idle): bail out;
                        // snapshot has its own completion logic.
                        if (!isSnapshotSplit
                                && streamingStartTime < 0
                                && searchTimeoutMs > 0
                                && System.currentTimeMillis() - startTime > searchTimeoutMs) {
                            LOG.warn(
                                    "Streaming not started within {} ms for jobId={} taskId={}, "
                                            + "stopping to commit offset",
                                    searchTimeoutMs,
                                    writeRecordRequest.getJobId(),
                                    writeRecordRequest.getTaskId());
                            break;
                        }

                        // Check if should stop
                        long elapsedTime =
                                streamingStartTime > 0
                                        ? System.currentTimeMillis() - streamingStartTime
                                        : 0;
                        boolean timeoutReached =
                                streamingStartTime > 0
                                        && maxIntervalMillis > 0
                                        && elapsedTime >= maxIntervalMillis;

                        if (shouldStop(
                                sourceReader,
                                isSnapshotSplit,
                                scannedRows > 0,
                                lastMessageIsHeartbeat,
                                elapsedTime,
                                maxIntervalMillis,
                                timeoutReached)) {
                            break;
                        }
                        continue;
                    }

                    if (streamingStartTime < 0) {
                        streamingStartTime = System.currentTimeMillis();
                        LOG.info(
                                "Streaming phase started after {} ms setup for jobId={} taskId={}",
                                streamingStartTime - startTime,
                                writeRecordRequest.getJobId(),
                                writeRecordRequest.getTaskId());
                    }

                    while (recordIterator.hasNext()) {
                        // streamload backpressure can stall this loop past the reaper timeout
                        Env.getCurrentEnv().keepAlive(writeRecordRequest.getJobId());
                        // A successor task took over: stop draining into the shared
                        // batchStreamLoad.
                        if (cancelled.getAsBoolean()
                                || !Env.getCurrentEnv()
                                        .isOwner(
                                                writeRecordRequest.getJobId(),
                                                writeRecordRequest.getTaskId())) {
                            LOG.info(
                                    "Task {} displaced mid-write for job {} after {} rows, stop writing",
                                    writeRecordRequest.getTaskId(),
                                    writeRecordRequest.getJobId(),
                                    scannedRows);
                            shouldStop = true;
                            break;
                        }
                        SourceRecord element = recordIterator.next();

                        // Check if this is a heartbeat message
                        if (isHeartbeatEvent(element)) {
                            heartbeatCount++;

                            // Mark last message as heartbeat (only for binlog split)
                            if (!isSnapshotSplit) {
                                lastMessageIsHeartbeat = true;
                            }

                            // If already timeout, stop immediately when heartbeat received
                            long elapsedTime = System.currentTimeMillis() - streamingStartTime;
                            boolean timeoutReached =
                                    streamingStartTime > 0
                                            && maxIntervalMillis > 0
                                            && elapsedTime >= maxIntervalMillis;

                            if (!isSnapshotSplit && timeoutReached && !shouldStop) {
                                LOG.info(
                                        "Binlog split max interval reached; draining current batch before stopping");
                                shouldStop = true;
                            }
                            // Drain the rest of this batch instead of breaking: records after the
                            // heartbeat are already dequeued and the reused reader won't re-read
                            // them.
                            continue;
                        }

                        // Process data messages
                        DeserializeResult result =
                                sourceReader.deserialize(deserializeContext, element);

                        if (result.getType() == DeserializeResult.Type.SCHEMA_CHANGE) {
                            // Flush pending data before DDL
                            batchStreamLoad.forceFlush();
                            validateUnsupportedSchemaChange(writeRecordRequest, result);
                            if (!CollectionUtils.isEmpty(result.getSchemaChanges())) {
                                ddlCount += result.getSchemaChanges().size();
                            }
                            SchemaChangeManager.executeChanges(
                                    feAddr,
                                    targetDb,
                                    token,
                                    writeRecordRequest.getJobId(),
                                    result.getSchemaChanges());
                            hasSchemaChanges = true;
                            sourceReader.applySchemaChange(result.getUpdatedSchemas());
                            lastMessageIsHeartbeat = false;
                        }
                        if (!CollectionUtils.isEmpty(result.getRecords())) {
                            String table = extractTable(element);
                            String dorisTable = targetTableMappings.getOrDefault(table, table);
                            for (String record : result.getRecords()) {
                                scannedRows++;
                                batchStreamLoad.writeRecord(
                                        targetDb,
                                        dorisTable,
                                        record.getBytes(StandardCharsets.UTF_8));
                            }
                            // Mark last message as data (not heartbeat)
                            lastMessageIsHeartbeat = false;
                            taskProgressMap
                                    .computeIfAbsent(
                                            writeRecordRequest.getTaskId(), k -> new AtomicLong())
                                    .set(scannedRows);
                        }
                    }
                }
            }
            LOG.info(
                    "Fetched {} records, {} DDLs and {} heartbeats in {} ms for jobId={} taskId={}",
                    scannedRows,
                    ddlCount,
                    heartbeatCount,
                    System.currentTimeMillis() - startTime,
                    writeRecordRequest.getJobId(),
                    writeRecordRequest.getTaskId());

        } finally {
            stillOwner =
                    Env.getCurrentEnv()
                            .isOwner(writeRecordRequest.getJobId(), writeRecordRequest.getTaskId());
            // A displaced task must not touch the reader (finishSplitRecords would kill the
            // successor's fetcher) nor commit anything.
            if (stillOwner) {
                cleanupReaderResources(
                        sourceReader,
                        writeRecordRequest.getJobId(),
                        readResult,
                        writeRecordRequest.isReuseReader());
            } else if (cancelled.getAsBoolean()) {
                // Cancellation may detach the source just before prepare opens its reader.
                sourceReader.release(writeRecordRequest);
            }
        }
        if (!stillOwner) {
            LOG.info(
                    "Skip commit for job {} task {}: reader released or taken over",
                    writeRecordRequest.getJobId(),
                    writeRecordRequest.getTaskId());
            return;
        }

        // 3. Extract offset from split state
        List<Map<String, String>> metaResponse = extractOffsetMeta(sourceReader, readResult);
        // 4. wait all stream load finish
        batchStreamLoad.forceFlush();

        if (cancelled.getAsBoolean()
                || !Env.getCurrentEnv()
                        .isOwner(writeRecordRequest.getJobId(), writeRecordRequest.getTaskId())) {
            return;
        }

        // 5. request fe api update offset
        // The offset must be reset before commitOffset to prevent the next taskId from being create
        // by the fe.
        batchStreamLoad.resetTaskId();

        // Serialize tableSchemas back to FE when:
        // 1. The source schema was updated, including ignored target DDL, OR
        // 2. It's an incremental split AND FE had no schema or was missing a configured table's
        //    schema. This covers incremental-only startup, the first incremental round after
        //    snapshot completes, and added tables whose schemas have not been committed to FE.
        String tableSchemas = null;
        if (hasSchemaChanges || (!isSnapshotSplit && sourceReader.isSchemaReportRequired())) {
            tableSchemas = sourceReader.serializeTableSchemas();
        }
        // own taskId, never the shared currentTaskId: FE rejects it if another task took over
        batchStreamLoad.commitOffset(
                writeRecordRequest.getTaskId(),
                metaResponse,
                scannedRows,
                batchStreamLoad.getLoadStatistic(),
                tableSchemas);
        taskProgressMap.remove(writeRecordRequest.getTaskId());
    }

    private void validateUnsupportedSchemaChange(
            WriteRecordRequest request, DeserializeResult result) throws IOException {
        if (result.getUnsupportedReason() == null) {
            return;
        }
        if (!request.isTolerateSchemaChange()) {
            throw new IOException(
                    TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED
                            + " "
                            + result.getUnsupportedReason()
                            + ". "
                            + SCHEMA_CHANGE_RECOVERY_HINT);
        }
        try {
            SchemaChangeManager.validateTargetSchemas(
                    request.getFrontendAddress(),
                    request.getTargetDb(),
                    request.getToken(),
                    request.getJobId(),
                    result.getUpdatedSchemas(),
                    request.getConfig());
        } catch (IOException e) {
            IOException failure =
                    new IOException(
                            TaskFailureRequest.SCHEMA_CHANGE_UNSUPPORTED
                                    + " "
                                    + result.getUnsupportedReason()
                                    + ". Doris target: "
                                    + e.getMessage()
                                    + ". "
                                    + SCHEMA_CHANGE_RECOVERY_HINT);
            // The root message drives FE's pause classification.
            failure.addSuppressed(e);
            throw failure;
        }
        LOG.warn(
                "[SCHEMA-CHANGE-TOLERATED] Job {}: target column names verified;"
                        + " target types and keys are not checked. {}",
                request.getJobId(),
                result.getUnsupportedReason());
    }

    public static boolean isHeartbeatEvent(SourceRecord record) {
        Schema valueSchema = record.valueSchema();
        return valueSchema != null
                && SCHEMA_HEARTBEAT_EVENT_KEY_NAME.equalsIgnoreCase(valueSchema.name());
    }

    /**
     * Determine if we should stop polling.
     *
     * @param isSnapshotSplit whether this is a snapshot split
     * @param hasData whether we have received any data
     * @param lastMessageIsHeartbeat whether the last message is a heartbeat
     * @param elapsedTime total elapsed time in milliseconds
     * @param maxIntervalMillis max interval in milliseconds
     * @param timeoutReached whether timeout is reached
     * @return true if should stop, false if should continue
     */
    private boolean shouldStop(
            SourceReader sourceReader,
            boolean isSnapshotSplit,
            boolean hasData,
            boolean lastMessageIsHeartbeat,
            long elapsedTime,
            long maxIntervalMillis,
            boolean timeoutReached) {

        // Snapshot split: wait until every split has received its high-watermark event;
        // an empty poll alone is not a finish signal under pollWithoutBuffer where the
        // fetcher returns one ChangeEventQueue batch at a time.
        if (isSnapshotSplit) {
            if (!sourceReader.isSnapshotFinished()) {
                return false;
            }
            LOG.info(
                    "Snapshot split finished, no more data available. Total elapsed: {} ms",
                    elapsedTime);
            return true;
        }

        // 2. Not timeout yet: continue waiting
        if (!timeoutReached) {
            return false;
        }

        // === Below are checks after timeout is reached ===

        // 3. No data received after timeout: stop
        if (!hasData) {
            LOG.info("No data received after timeout, stopping. Elapsed: {} ms", elapsedTime);
            return true;
        }

        // 5. Binlog split + last message is heartbeat: stop immediately
        if (lastMessageIsHeartbeat) {
            LOG.info("Binlog split timeout and last message is heartbeat, stopping");
            return true;
        }

        // 6. Binlog split + no heartbeat yet: wait for heartbeat with timeout protection
        if (elapsedTime > maxIntervalMillis + Constants.DEBEZIUM_HEARTBEAT_INTERVAL_MS * 3) {
            LOG.warn(
                    "Binlog split heartbeat wait timeout after {} ms, force stopping. Total elapsed: {} ms",
                    elapsedTime - maxIntervalMillis,
                    elapsedTime);
            return true;
        }

        // Continue waiting for heartbeat
        return false;
    }

    private synchronized DorisBatchStreamLoad getOrCreateBatchStreamLoad(
            WriteRecordRequest writeRecordRequest) {
        DorisBatchStreamLoad previous = batchStreamLoadMap.get(writeRecordRequest.getJobId());
        String previousTaskId = previous == null ? null : previous.getCurrentTaskId();
        if (previousTaskId != null) {
            // The previous task has not finished flushing; isolate its in-flight loads.
            closeJobStreamLoad(writeRecordRequest.getJobId());
        }
        DorisBatchStreamLoad batchStreamLoad =
                batchStreamLoadMap.computeIfAbsent(
                        writeRecordRequest.getJobId(),
                        k -> {
                            LOG.info(
                                    "Create DorisBatchStreamLoad for jobId={}",
                                    writeRecordRequest.getJobId());
                            return new DorisBatchStreamLoad(
                                    writeRecordRequest.getJobId(),
                                    writeRecordRequest.getTargetDb());
                        });
        batchStreamLoad.setCurrentTaskId(writeRecordRequest.getTaskId());
        batchStreamLoad.setFrontendAddress(writeRecordRequest.getFrontendAddress());
        batchStreamLoad.setToken(writeRecordRequest.getToken());
        batchStreamLoad.setDorisUser(writeRecordRequest.getDorisUser());
        batchStreamLoad.setLoadProps(writeRecordRequest.getStreamLoadProps());
        batchStreamLoad.getLoadStatistic().clear();
        return batchStreamLoad;
    }

    private synchronized void closeTaskStreamLoad(String jobId, String taskId) {
        // Check and remove under the acquisition lock so stale failures cannot close a new writer.
        if (Env.getCurrentEnv().isOwner(jobId, taskId)) {
            closeJobStreamLoad(jobId);
        }
    }

    public synchronized void closeJobStreamLoad(String jobId) {
        DorisBatchStreamLoad batchStreamLoad = batchStreamLoadMap.remove(jobId);
        if (batchStreamLoad != null) {
            LOG.info("Close DorisBatchStreamLoad for jobId={}", jobId);
            batchStreamLoad.close();
            batchStreamLoad = null;
        }
    }

    private String extractTable(SourceRecord record) {
        Struct value = (Struct) record.value();
        return value.getStruct(Envelope.FieldName.SOURCE).getString("table");
    }

    public String getTaskFailReason(String taskId) {
        String taskReason = taskErrorMaps.getIfPresent(taskId);
        taskErrorMaps.invalidate(taskId);
        return taskReason == null ? "" : taskReason;
    }

    public void cancelTask(String jobId, String taskId) {
        taskScheduler.cancel(jobId, taskId);
    }

    @jakarta.annotation.PreDestroy
    public void closeTaskScheduler() {
        taskScheduler.close();
    }

    public StreamingTaskStatus getTaskStatus(String taskId) {
        // On failure, drop progress so FE won't renew the deadline on a failed task.
        String reason = taskErrorMaps.getIfPresent(taskId);
        taskErrorMaps.invalidate(taskId);
        if (StringUtils.isNotEmpty(reason)) {
            return new StreamingTaskStatus(-1, reason);
        }
        AtomicLong scannedRows = taskProgressMap.get(taskId);
        return new StreamingTaskStatus(
                scannedRows == null ? -1 : scannedRows.get(),
                taskScheduler.getResourceWaitReason(taskId));
    }

    /**
     * Clean up reader resources: commit source offset and finish split records.
     *
     * @param sourceReader the source reader
     * @param jobId the job id
     * @param readResult the read result containing split information
     */
    private void cleanupReaderResources(
            SourceReader sourceReader,
            String jobId,
            SplitReadResult readResult,
            boolean reuseReader) {
        boolean isSnapshotSplit =
                readResult != null
                        && readResult.getSplit() != null
                        && sourceReader.isSnapshotSplit(readResult.getSplit());
        try {
            // The LSN in the commit is the current offset, which is the offset from the last
            // successful write.
            // Therefore, even if a subsequent write fails, it will not affect the commit.
            if (readResult != null && readResult.getSplit() != null) {
                sourceReader.commitSourceOffset(jobId, readResult.getSplit());
            }
        } finally {
            // Keep the binlog reader alive only when FE asked to reuse it; else close each round.
            if (isSnapshotSplit || !reuseReader) {
                sourceReader.finishSplitRecords();
            }
        }
    }

    /**
     * Extract offset metadata from split state.
     *
     * <p>This method handles both snapshot splits and binlog splits, extracting the appropriate
     * offset information through the SourceReader interface. For snapshot splits:
     * [{"splitId":"tbl:1",...},...]
     *
     * <p>For Binlog Split:
     * [{"splitId":"binlog_split","fileName":"mysql-bin.000001","pos":"12345",...}]
     *
     * @param sourceReader the source reader
     * @param readResult the read result containing splits and split states
     * @return offset metadata map
     * @throws RuntimeException if split state is null or split type is unknown
     */
    private List<Map<String, String>> extractOffsetMeta(
            SourceReader sourceReader, SplitReadResult readResult) throws JsonProcessingException {
        Preconditions.checkNotNull(readResult, "readResult must not be null");

        if (readResult.getSplitState() == null) {
            throw new RuntimeException("split state is null");
        }

        SourceSplit split = readResult.getSplit();
        List<Map<String, String>> commitOffsets = new ArrayList<>();
        if (sourceReader.isSnapshotSplit(split)) {
            // Unified format for both single and multiple splits
            List<SourceSplit> allSplits = readResult.getSplits();
            Map<String, Object> allStates = readResult.getSplitStates();

            for (SourceSplit currentSplit : allSplits) {
                String splitId = currentSplit.splitId();
                Object currentState = allStates.get(splitId);
                Preconditions.checkNotNull(
                        currentState, "Split state not found for splitId: " + splitId);

                Map<String, String> highWatermark =
                        sourceReader.extractSnapshotStateOffset(currentState);
                Map<String, String> splitInfo = new HashMap<>();
                splitInfo.put(SourceReader.SPLIT_ID, splitId);
                splitInfo.putAll(highWatermark);
                commitOffsets.add(splitInfo);
            }
        } else if (sourceReader.isBinlogSplit(split)) {
            Map<String, String> offsetRes =
                    sourceReader.extractBinlogStateOffset(readResult.getSplitState());
            offsetRes.put(SPLIT_ID, BinlogSplit.BINLOG_SPLIT_ID);
            commitOffsets.add(offsetRes);
        } else {
            throw new RuntimeException("Unknown split type: " + split.getClass().getName());
        }
        return commitOffsets;
    }

    static void putMinimumWatermarkFirst(SourceReader reader, List<Map<String, String>> offsets) {
        int minimumIndex = 0;
        for (int i = 1; i < offsets.size(); i++) {
            if (reader.compareOffset(
                            new CompareOffsetRequest(
                                    new HashMap<>(offsets.get(i)),
                                    new HashMap<>(offsets.get(minimumIndex))))
                    < 0) {
                minimumIndex = i;
            }
        }
        Collections.swap(offsets, 0, minimumIndex);
        Map<String, String> minimum = new HashMap<>(offsets.get(0));
        minimum.put(DataSourceConfigKeys.COMPACT_SNAPSHOT_OFFSET, "1");
        offsets.set(0, minimum);
    }

    public List<Map<String, String>> getOffsetWithTaskId(String taskId) {
        List<Map<String, String>> taskOffset = taskOffsetCache.remove(taskId);
        return taskOffset == null ? new ArrayList<>() : taskOffset;
    }
}
