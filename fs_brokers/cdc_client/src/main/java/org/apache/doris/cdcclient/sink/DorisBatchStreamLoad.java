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

package org.apache.doris.cdcclient.sink;

import org.apache.doris.cdcclient.common.CdcResourceManager;
import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.exception.StreamLoadException;
import org.apache.doris.cdcclient.utils.HttpUtil;
import org.apache.doris.job.cdc.request.CommitOffsetRequest;
import org.apache.doris.job.cdc.request.TaskFailureRequest;
import org.apache.doris.job.cdc.request.WriteRecordRequest;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.util.EntityUtils;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One Stream Load queue and worker per job. */
public class DorisBatchStreamLoad implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(DorisBatchStreamLoad.class);
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final List<String> DORIS_SUCCESS_STATUS =
            new ArrayList<>(Arrays.asList("Success", "Publish Timeout"));
    private final int FLUSH_QUEUE_SIZE = 1;
    private final long STREAM_LOAD_MAX_BYTES = 500 * 1024 * 1024L; // 500MB
    private final int RETRY = 3;
    private final byte[] lineDelimiter = "\n".getBytes();
    private static final String LOAD_URL_PATTERN = "%s/api/%s/%s/_stream_load";
    private static final String COMMIT_URL_PATTERN = "%s/api/streaming/commit_offset";
    private static final String REPORT_FAILURE_URL_PATTERN = "%s/api/streaming/report_task_failure";
    // best-effort notification: short timeout so an unreachable FE can't pin the data-write thread
    private static final int REPORT_FAILURE_TIMEOUT_MS = 60 * 1000;
    private final String hostPort = Env.getCurrentEnv().getBackendHostPort();
    private final Object stateLock = new Object();
    private final Map<String, BatchRecordBuffer> bufferMap = new ConcurrentHashMap<>();
    // Guarded by stateLock. Excludes queued batches and in-flight retries.
    private long pendingFlushBytes;
    private final BlockingQueue<LoadBatch> flushQueue = new LinkedBlockingDeque<>(FLUSH_QUEUE_SIZE);
    private volatile TaskState currentTask;
    private Thread worker;
    private long idleSinceNanos;
    private final Consumer<DorisBatchStreamLoad> onIdle;
    private final long maxBlockedBytes = STREAM_LOAD_MAX_BYTES * 2;
    private final AtomicLong currentCacheBytes = new AtomicLong(0L);
    private final Lock lock = new ReentrantLock();
    private final Condition block = lock.newCondition();
    private final CdcResourceManager resources = Env.getCurrentEnv().getCdcResourceManager();
    private final String jobId;

    // A late PUT must use the original task's credentials, label and statistics.
    private static final class TaskState {
        private final String taskId;
        private final String targetDb;
        private final String frontendAddress;
        private final String token;
        private final String dorisUser;
        private final Map<String, String> loadProps;
        private final LoadStatistic loadStatistic = new LoadStatistic();
        private volatile Throwable exception;

        private TaskState(WriteRecordRequest request) {
            taskId = request.getTaskId();
            targetDb = request.getTargetDb();
            frontendAddress = request.getFrontendAddress();
            token = request.getToken();
            dorisUser = request.getDorisUser();
            loadProps = request.getStreamLoadProps();
        }
    }

    private record LoadBatch(TaskState task, BatchRecordBuffer buffer) {}

    public DorisBatchStreamLoad(String jobId) {
        this(jobId, ignored -> {});
    }

    public DorisBatchStreamLoad(String jobId, Consumer<DorisBatchStreamLoad> onIdle) {
        this.jobId = jobId;
        this.onIdle = onIdle;
    }

    Thread newWorker() {
        return new DefaultThreadFactory("stream-load-executor-" + jobId).newThread(this::run);
    }

    long idleTimeoutNanos() {
        return TimeUnit.MINUTES.toNanos(2);
    }

    public boolean isIdle() {
        synchronized (stateLock) {
            return currentTask == null && worker == null;
        }
    }

    public void prepareTask(WriteRecordRequest request) {
        if (Thread.currentThread().isInterrupted()) {
            throw new StreamLoadException(
                    "Interrupted starting Stream Load for job " + jobId,
                    new InterruptedException());
        }
        synchronized (stateLock) {
            if (worker == null) {
                Thread next = newWorker();
                next.start();
                worker = next;
            }
            currentTask = new TaskState(request);
            // Displace the old producer before draining the queue wakes a blocked put().
            clearPendingBuffers();
        }
    }

    public void closeTask(String taskId) {
        synchronized (stateLock) {
            if (currentTask != null && taskId.equals(currentTask.taskId)) {
                currentTask = null;
                idleSinceNanos = System.nanoTime();
                clearPendingBuffers();
            }
        }
    }

    private TaskState requireCurrentTask(String taskId) {
        TaskState task = currentTask;
        if (task == null || !task.taskId.equals(taskId)) {
            throw new StreamLoadException("Stream Load closed for job " + jobId);
        }
        return task;
    }

    public void writeRecord(String taskId, String table, byte[] record) {
        TaskState task = requireCurrentTask(taskId);
        String bufferKey = getTableIdentifier(task.targetDb, table);
        long tableBytes;
        long pendingBytes;
        synchronized (stateLock) {
            checkFlushException(task);
            BatchRecordBuffer buffer =
                    bufferMap.computeIfAbsent(
                            bufferKey,
                            k ->
                                    new BatchRecordBuffer(
                                            task.targetDb,
                                            table,
                                            this.lineDelimiter,
                                            this::updateBufferedBytes));
            pendingFlushBytes += buffer.insert(record);
            pendingBytes = pendingFlushBytes;
            tableBytes = buffer.getBufferSizeBytes();
        }

        long jobBufferedBytes = currentCacheBytes.get();
        long processSinkBufferedBytes = resources.getSinkBufferedBytes();
        if (jobBufferedBytes > maxBlockedBytes
                || (pendingBytes >= resources.getSinkEarlyFlushMinBytes()
                        && processSinkBufferedBytes > resources.getSinkByteLimit())) {
            LOG.info(
                    "Early Stream Load flush, jobId={}, taskId={}, jobBufferedBytes={}/{}, "
                            + "pendingFlushBytes={}, earlyFlushMinBytes={}, processSinkBufferedBytes={}/{}",
                    jobId,
                    task.taskId,
                    jobBufferedBytes,
                    maxBlockedBytes,
                    pendingBytes,
                    resources.getSinkEarlyFlushMinBytes(),
                    processSinkBufferedBytes,
                    resources.getSinkByteLimit());
            forceFlush(taskId);
            lock.lock();
            try {
                while (currentCacheBytes.get() >= maxBlockedBytes) {
                    checkFlushException(task);
                    LOG.info(
                            "Cache full, waiting for flush, currentBytes: {}, maxBlockedBytes: {}",
                            currentCacheBytes.get(),
                            maxBlockedBytes);
                    block.await(1, TimeUnit.SECONDS);
                }
            } catch (InterruptedException e) {
                task.exception = e;
                throw new RuntimeException(e);
            } finally {
                lock.unlock();
            }
        } else if (tableBytes >= STREAM_LOAD_MAX_BYTES) {
            // Single table flush according to the STREAM_LOAD_MAX_BYTES
            bufferFullFlush(taskId, bufferKey);
        }
    }

    synchronized void bufferFullFlush(String taskId, String bufferKey) {
        flushBuffer(requireCurrentTask(taskId), bufferKey);
    }

    public synchronized void forceFlush(String taskId) {
        TaskState task = requireCurrentTask(taskId);
        for (String key : bufferMap.keySet()) {
            flushBuffer(task, key);
        }
        waitAsyncLoadFinish(task);
    }

    private void flushBuffer(TaskState task, String bufferKey) {
        BatchRecordBuffer buffer;
        synchronized (stateLock) {
            checkFlushException(task);
            buffer = bufferMap.remove(bufferKey);
            if (buffer == null) {
                LOG.info("buffer key is not exist {}, skipped", bufferKey);
                return;
            }
            pendingFlushBytes -= buffer.getBufferSizeBytes();
        }
        buffer.setLabelName(UUID.randomUUID().toString().replace("-", ""));
        LOG.debug("flush buffer for key {} with label {}", bufferKey, buffer.getLabelName());
        putRecordToFlushQueue(task, buffer);
    }

    private void putRecordToFlushQueue(TaskState task, BatchRecordBuffer buffer) {
        LoadBatch batch = new LoadBatch(task, buffer);
        boolean queued = false;
        try {
            checkFlushException(task);
            flushQueue.put(batch);
            queued = true;
            // When the load thread reports an error, the flushQueue will be cleared,
            // and need to force a check for the exception.
            checkFlushException(task);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new StreamLoadException("Interrupted queuing Stream Load batch", e);
        } finally {
            if (!queued) {
                buffer.close();
            } else {
                boolean failedOrClosed = task.exception != null || currentTask != task;
                // Reclaim only queued batches; the worker releases batches it already took.
                if (failedOrClosed && flushQueue.remove(batch)) {
                    buffer.close();
                }
            }
        }
    }

    private void checkFlushException(TaskState task) {
        if (task.exception != null) {
            throw new StreamLoadException(task.exception);
        }
        if (currentTask != task) {
            throw new StreamLoadException("Stream Load closed for job " + jobId);
        }
    }

    private void waitAsyncLoadFinish(TaskState task) {
        // Enqueuing one more marker than the queue can hold ensures the worker has
        // consumed the first marker and finished every preceding load.
        for (int i = 0; i <= FLUSH_QUEUE_SIZE; i++) {
            putRecordToFlushQueue(task, new BatchRecordBuffer());
        }
    }

    private String getTableIdentifier(String database, String table) {
        return database + "." + table;
    }

    public void close() {
        synchronized (stateLock) {
            currentTask = null;
            clearPendingBuffers();
        }
        // Drain first to unblock put(), then exclude the producer before waking an idle loader.
        synchronized (this) {
            flushQueue.offer(new LoadBatch(null, new BatchRecordBuffer()));
        }
    }

    // Guarded by stateLock. In-flight batches are released by the worker.
    private void clearPendingBuffers() {
        for (BatchRecordBuffer buffer : bufferMap.values()) {
            buffer.close();
        }
        bufferMap.clear();
        pendingFlushBytes = 0;
        // Drain the queue to unblock writers in put() and release each batch's byte accounting.
        LoadBatch pending;
        while ((pending = flushQueue.poll()) != null) {
            pending.buffer.close();
        }
    }

    private void updateBufferedBytes(long deltaBytes) {
        long previousBytes = currentCacheBytes.getAndAdd(deltaBytes);
        resources.addSinkBufferedBytes(deltaBytes);
        if (deltaBytes < 0) {
            LOG.info(
                    "Released Stream Load batch, jobId={}, cacheBeforeReleaseBytes={}, currentCacheBytes={}",
                    jobId,
                    previousBytes,
                    previousBytes + deltaBytes);
            lock.lock();
            try {
                block.signal();
            } finally {
                lock.unlock();
            }
        }
    }

    private void run() {
        LOG.info("LoadAsyncExecutor start for jobId {}", jobId);
        String stopReason;
        long waitNanos = idleTimeoutNanos();
        while (true) {
            LoadBatch batch;
            try {
                batch = flushQueue.poll(waitNanos, TimeUnit.NANOSECONDS);
                waitNanos = idleTimeoutNanos();
                if (batch == null) {
                    // Start the idle interval at task completion, even during a long empty poll.
                    synchronized (stateLock) {
                        if (currentTask != null) {
                            continue;
                        }
                        waitNanos -= System.nanoTime() - idleSinceNanos;
                        if (waitNanos > 0) {
                            continue;
                        }
                        worker = null;
                    }
                    // The coordinator acquires its lock before stateLock during takeover.
                    onIdle.accept(this);
                    stopReason = "idle_timeout";
                    break;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                stopReason = "interrupted";
                break;
            }
            TaskState task = batch.task;
            if (task == null) {
                stopReason = "job_closed";
                break;
            }
            BatchRecordBuffer buffer = batch.buffer;
            try {
                // A buffer without a label is a flush marker.
                if (buffer.getLabelName() != null && currentTask == task) {
                    load(task, buffer);
                }
            } catch (Exception e) {
                synchronized (stateLock) {
                    if (currentTask == task) {
                        LOG.error("worker running error", e);
                        task.exception = e;
                        clearPendingBuffers();
                    }
                }
            } finally {
                // Publish a load failure before releasing bytes and waking the writer.
                buffer.close();
            }
        }
        LOG.info("LoadAsyncExecutor stop for jobId {}, reason={}", jobId, stopReason);
    }

    private void load(TaskState task, BatchRecordBuffer buffer) throws IOException {
        BatchBufferHttpEntity entity = new BatchBufferHttpEntity(buffer);
        HttpPutBuilder putBuilder = new HttpPutBuilder();

        String loadUrl =
                String.format(
                        LOAD_URL_PATTERN,
                        Env.getCurrentEnv().getBackendInternalHttpUrl(),
                        task.targetDb,
                        buffer.getTable());
        String finalLabel = String.format("%s_%s_%s", jobId, task.taskId, buffer.getLabelName());
        putBuilder
                .setUrl(loadUrl)
                .addProperties(task.loadProps)
                .addTokenAuth(task.token)
                .baseAuth(task.dorisUser, "")
                .setLabel(finalLabel)
                .formatJson()
                .addCommonHeader()
                .addHiddenColumns(true)
                .setEntity(entity);

        Throwable firstEx = null;
        Throwable resEx = null;
        int retry = 0;
        while (retry <= RETRY) {
            LOG.info("stream load started for {} on host {}", putBuilder.getLabel(), hostPort);
            try (CloseableHttpClient httpClient = HttpUtil.getHttpClient()) {
                checkFlushException(task);
                try (CloseableHttpResponse response = httpClient.execute(putBuilder.build())) {
                    int statusCode = response.getStatusLine().getStatusCode();
                    String reason = response.getStatusLine().toString();
                    if (statusCode == 200 && response.getEntity() != null) {
                        String loadResult = EntityUtils.toString(response.getEntity());
                        LOG.info("load Result {}", loadResult);
                        RespContent respContent =
                                OBJECT_MAPPER.readValue(loadResult, RespContent.class);
                        if (DORIS_SUCCESS_STATUS.contains(respContent.getStatus())) {
                            task.loadStatistic.add(respContent);
                            return;
                        } else {
                            String errMsg = null;
                            if (StringUtils.isBlank(respContent.getMessage())
                                    && StringUtils.isBlank(respContent.getErrorURL())) {
                                // sometimes stream load will not return message
                                errMsg =
                                        String.format(
                                                "stream load error, response is %s", loadResult);
                                throw new StreamLoadException(errMsg);
                            } else {
                                // Carry FirstErrorMsg (the first rejected row detail) so the
                                // task error surfaced to FE is actionable, not just an URL.
                                StringBuilder msg = new StringBuilder("stream load error: ");
                                msg.append(respContent.getMessage());
                                if (StringUtils.isNotBlank(respContent.getFirstErrorMsg())) {
                                    msg.append(", first_error_msg: ")
                                            .append(respContent.getFirstErrorMsg());
                                }
                                msg.append(", see more in ").append(respContent.getErrorURL());
                                errMsg = msg.toString();
                            }
                            throw new StreamLoadException(errMsg);
                        }
                    }
                    LOG.error("stream load failed with {}, reason {}, to retry", hostPort, reason);
                    if (firstEx == null) {
                        firstEx = new StreamLoadException("stream load failed with: " + reason);
                    }
                    if (retry == RETRY) {
                        resEx = new StreamLoadException("stream load failed with: " + reason);
                    }
                } catch (Exception ex) {
                    if (firstEx == null) {
                        firstEx = ex;
                    }
                    resEx = ex;
                    LOG.error("stream load error with {}, to retry, cause by", hostPort, ex);
                }
            }
            retry++;
            try {
                Thread.sleep(retry * 1000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        }
        String table = buffer.getTableIdentifier();
        if (retry >= RETRY) {
            String firstError = getLoadErrorMessage(firstEx);
            String lastError = getLoadErrorMessage(resEx);
            String error =
                    firstError.equals(lastError)
                            ? firstError
                            : "First error: " + firstError + ", Last error: " + lastError;
            // PipelineCoordinator only reports the root cause to the job.
            throw new StreamLoadException("Target table " + table + ", " + error);
        }
    }

    private String getLoadErrorMessage(Throwable error) {
        return error instanceof StreamLoadException
                ? error.getMessage()
                : ExceptionUtils.getRootCauseMessage(error);
    }

    static class DefaultThreadFactory implements ThreadFactory {
        private static final AtomicInteger poolNumber = new AtomicInteger(1);
        private final AtomicInteger threadNumber = new AtomicInteger(1);
        private final String namePrefix;

        DefaultThreadFactory(String name) {
            namePrefix = "pool-" + poolNumber.getAndIncrement() + "-" + name + "-";
        }

        public Thread newThread(Runnable r) {
            Thread t = new Thread(r, namePrefix + threadNumber.getAndIncrement());
            t.setDaemon(true);
            return t;
        }
    }

    /** Commit this task's offset and load statistics to the frontend. */
    public void commitOffset(
            String taskId, List<Map<String, String>> meta, long scannedRows, String tableSchemas) {
        TaskState task = requireCurrentTask(taskId);
        LoadStatistic loadStatistic = task.loadStatistic;
        try {
            String url =
                    String.format(
                            COMMIT_URL_PATTERN,
                            Env.getCurrentEnv().getInternalHttpUrl(task.frontendAddress));
            CommitOffsetRequest commitRequest =
                    CommitOffsetRequest.builder()
                            .offset(OBJECT_MAPPER.writeValueAsString(meta))
                            .jobId(Long.parseLong(jobId))
                            .taskId(Long.parseLong(taskId))
                            .scannedRows(scannedRows)
                            .filteredRows(loadStatistic.getFilteredRows())
                            .loadedRows(loadStatistic.getLoadedRows())
                            .loadBytes(loadStatistic.getLoadBytes())
                            .tableSchemas(tableSchemas)
                            .build();
            String param = OBJECT_MAPPER.writeValueAsString(commitRequest);

            HttpPutBuilder builder =
                    new HttpPutBuilder()
                            .addCommonHeader()
                            .addBodyContentType()
                            .addTokenAuth(task.token)
                            .setUrl(url)
                            .commit()
                            .setEntity(new StringEntity(param));

            LOG.info(
                    "commit offset for jobId {} taskId {}, commitRequest {}",
                    jobId,
                    taskId,
                    commitRequest.toString());
            Throwable resEx = null;
            int retry = 0;
            while (retry <= RETRY) {
                try (CloseableHttpClient httpClient = HttpUtil.getHttpClient()) {
                    try (CloseableHttpResponse httpResponse = httpClient.execute(builder.build())) {
                        int statusCode = httpResponse.getStatusLine().getStatusCode();
                        String reason = httpResponse.getStatusLine().toString();
                        String responseBody =
                                httpResponse.getEntity() != null
                                        ? EntityUtils.toString(httpResponse.getEntity())
                                        : "";
                        LOG.info("commit result {}", responseBody);
                        if (statusCode == 200) {
                            JsonNode root = OBJECT_MAPPER.readTree(responseBody);
                            JsonNode code = root.get("code");
                            if (code != null && code.asInt() == 0) {
                                LOG.info(
                                        "commit offset for jobId {} taskId {} successfully",
                                        jobId,
                                        taskId);
                                return;
                            }
                            JsonNode data = root.get("data");
                            JsonNode msg = root.get("msg");
                            if (data != null
                                    && data.isTextual()
                                    && StringUtils.isNotBlank(data.asText())) {
                                reason = data.asText();
                            } else if (msg != null
                                    && msg.isTextual()
                                    && StringUtils.isNotBlank(msg.asText())) {
                                reason = msg.asText();
                            }
                        }
                        LOG.error(
                                "commit offset failed with {}, reason {}, to retry",
                                hostPort,
                                reason);
                        if (retry == RETRY) {
                            resEx = new StreamLoadException("commit offset failed with: " + reason);
                        }
                    } catch (Exception ex) {
                        resEx = ex;
                        LOG.error("commit offset error with {}, to retry, cause by", hostPort, ex);
                    }
                }
                retry++;
                if (retry <= RETRY) {
                    try {
                        Thread.sleep(retry * 1000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException(e);
                    }
                }
            }

            if (retry > RETRY) {
                throw new StreamLoadException(
                        "commit offset error: "
                                + (resEx != null ? resEx.getMessage() : "unknown error"),
                        resEx);
            }
        } catch (Exception ex) {
            LOG.error("Failed to commit offset, jobId={}", jobId, ex);
            throw new StreamLoadException("Failed to commit offset", ex);
        }
    }

    /**
     * Best-effort push: tell the FE a running task hit a hard write failure so it is failed within
     * seconds instead of waiting out the timeout budget. Never throws; if the push is lost the
     * progress-aware timeout on the FE is the backstop.
     */
    public static void reportTaskFailure(
            String frontendAddress, String token, String jobId, String taskId, String reason) {
        try {
            String url =
                    String.format(
                            REPORT_FAILURE_URL_PATTERN,
                            Env.getCurrentEnv().getInternalHttpUrl(frontendAddress));
            String param =
                    OBJECT_MAPPER.writeValueAsString(
                            TaskFailureRequest.builder()
                                    .jobId(Long.parseLong(jobId))
                                    .taskId(Long.parseLong(taskId))
                                    .reason(reason)
                                    .build());
            HttpPutBuilder builder =
                    new HttpPutBuilder()
                            .addCommonHeader()
                            .addBodyContentType()
                            .addTokenAuth(token)
                            .setUrl(url)
                            .setEntity(new StringEntity(param));
            try (CloseableHttpClient client = HttpUtil.getHttpClient(REPORT_FAILURE_TIMEOUT_MS);
                    CloseableHttpResponse resp = client.execute(builder.build())) {
                LOG.info(
                        "report task failure jobId={} taskId={} status={}",
                        jobId,
                        taskId,
                        resp.getStatusLine().getStatusCode());
            }
        } catch (Exception ex) {
            LOG.warn("report task failure failed, jobId={} taskId={}", jobId, taskId, ex);
        }
    }
}
