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

package org.apache.doris.cdcclient.common;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.doris.cdcclient.exception.CommonException;
import org.apache.doris.cdcclient.service.CdcTaskScheduler;
import org.apache.doris.cdcclient.service.CdcTaskScheduler.TaskPhase;
import org.apache.doris.cdcclient.service.PipelineCoordinator;
import org.apache.doris.cdcclient.source.reader.AbstractCdcSourceReader;
import org.apache.doris.cdcclient.source.reader.SourceReader;
import org.apache.doris.job.cdc.request.FetchRecordRequest;
import org.apache.doris.job.cdc.request.WriteRecordRequest;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.OutputStream;
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

@org.junit.jupiter.api.parallel.Isolated
class EnvTest {

    @AfterEach
    void resetTlsConfiguration() {
        Env env = Env.getCurrentEnv();
        env.setBackendHttpTlsEnabled(false);
        env.setBackendHttpSkipHostnameVerification(false);
        env.setBackendHttpTlsCaCertificatePath(null);
    }

    @Test
    void tvfRequestReplacesReaderOwnedByPreviousTask() throws Exception {
        Env env = Env.getCurrentEnv();
        PipelineCoordinator coordinator = new PipelineCoordinator(1);
        Method closeTvfReader =
                PipelineCoordinator.class.getDeclaredMethod(
                        "closeTvfReader", FetchRecordRequest.class, SourceReader.class);
        closeTvfReader.setAccessible(true);
        FetchRecordRequest firstRequest = tvfRequest("68168001", "first");
        FetchRecordRequest secondRequest = tvfRequest("68168001", "second");
        SourceReader first = env.getReaderAndClaim(firstRequest, firstRequest.getTaskId(), () -> false);
        try {
            SourceReader second = env.getReaderAndClaim(secondRequest, secondRequest.getTaskId(), () -> false);
            assertNotSame(first, second);
            // An already dispatched retry must not replace the successor's reader.
            assertThrows(CancellationException.class,
                    () -> env.getReaderAndClaim(firstRequest, firstRequest.getTaskId(), () -> true));
            assertSame(second, env.getReaderIfPresent(secondRequest.getJobId()));
            closeTvfReader.invoke(coordinator, firstRequest, first);
            assertSame(second, env.getReaderIfPresent(secondRequest.getJobId()));
            closeTvfReader.invoke(coordinator, secondRequest, second);
            assertNull(env.getReaderIfPresent(secondRequest.getJobId()));
        } finally {
            SourceReader reader = env.getReaderIfPresent(secondRequest.getJobId());
            if (reader != null) {
                reader.release(secondRequest);
            }
            env.close(secondRequest.getJobId());
        }
    }

    @Test
    void delayedIncrementalClaimCannotReplaceSuccessor() throws Exception {
        Env env = Env.getCurrentEnv();
        String job = "68168005";
        CountDownLatch dispatched = new CountDownLatch(1);
        CompletableFuture<Void> resume = new CompletableFuture<>();
        CountDownLatch finished = new CountDownLatch(1);
        try (var scheduler = new CdcTaskScheduler(env.getCdcResourceManager(), 2)) {
            var old = scheduler.submit(job, "101", TaskPhase.JOB_INCREMENTAL, () -> {
                var cancelled = scheduler.getCancellationSignal("101");
                dispatched.countDown();
                try {
                    // A worker waiting for the job lock can resume even after interruption.
                    resume.join();
                    env.getReaderAndClaim(tvfRequest(job, "101"), "101", cancelled);
                } finally {
                    finished.countDown();
                }
            });
            assertTrue(dispatched.await(5, TimeUnit.SECONDS));
            scheduler.submit(job, "102", TaskPhase.JOB_INCREMENTAL,
                    () -> env.getReaderAndClaim(tvfRequest(job, "102"), "102", () -> false))
                    .get(5, TimeUnit.SECONDS);
            resume.complete(null);
            assertTrue(finished.await(5, TimeUnit.SECONDS));
            assertTrue(env.isOwner(job, "102"));
            assertTrue(old.isCancelled());
        } finally {
            resume.complete(null);
            env.close(job);
        }
    }

    @Test
    void failedTvfPreparationRemovesClaimedReader() throws Exception {
        Env env = Env.getCurrentEnv();
        PipelineCoordinator coordinator = new PipelineCoordinator(1);
        FetchRecordRequest request = tvfRequest("68168002", "task");
        request.setMeta(Map.of("splits", List.of()));
        try {
            var result = coordinator.submitJobTvf(request, OutputStream.nullOutputStream());
            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
            CommonException exception = assertInstanceOf(CommonException.class, failure.getCause());
            assertEquals(
                    "Invalid meta format: 'splits' array is empty", exception.getCause().getMessage());
            assertNull(env.getReaderIfPresent(request.getJobId()));
        } finally {
            coordinator.closeTaskScheduler();
            SourceReader reader = env.getReaderIfPresent(request.getJobId());
            if (reader != null) {
                reader.release(request);
            }
            env.close(request.getJobId());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void onlySnapshotPreparationExtendsTheIdleTimeout(boolean preparing) {
        Env env = Env.getCurrentEnv();
        WriteRecordRequest request = new WriteRecordRequest();
        String jobId = "snapshot-admission";
        request.setJobId(jobId);
        request.setDataSource("POSTGRES");
        request.setMaxInterval(10);
        request.setTaskTimeoutMs(300_000);
        request.setConfig(Collections.emptyMap());
        AbstractCdcSourceReader reader =
                (AbstractCdcSourceReader) env.getReaderAndClaim(request, "1", () -> false);
        try {
            reader.setSnapshotQuota(env.getCdcResourceManager().newSnapshotQuota(jobId));
            reader.setPreparingSnapshot(preparing);
            long now = System.currentTimeMillis();
            env.releaseIdleReaders(now + 120_000);
            if (preparing) {
                assertSame(reader, env.getReaderIfPresent(jobId));
                env.releaseIdleReaders(now + 301_000);
            }
            assertNull(env.getReaderIfPresent(jobId));
            assertNull(reader.getSnapshotQuota());
        } finally {
            reader.release(request);
            env.close(jobId);
        }
    }

    @Test
    void fromToStillReusesReaderUnlessRebuildRequested() {
        Env env = Env.getCurrentEnv();
        WriteRecordRequest request = new WriteRecordRequest();
        request.setJobId("from-to-reader-reuse");
        request.setDataSource("POSTGRES");
        request.setConfig(Collections.emptyMap());
        SourceReader first = env.getReaderAndClaim(request, "first", () -> false);
        try {
            assertSame(first, env.getReaderAndClaim(request, "second", () -> false));
            request.setRebuildReader(true);
            assertNotSame(first, env.getReaderAndClaim(request, "third", () -> false));
        } finally {
            env.getReaderIfPresent(request.getJobId()).release(request);
            first.release(request);
            env.close(request.getJobId());
        }
    }

    @Test
    void getReaderIfPresentReturnsNullForUnknownJob() {
        // An off-target releaseReader RPC must be a no-op, never create a reader -> peek returns null.
        assertNull(Env.getCurrentEnv().getReaderIfPresent("no-such-job-id"));
    }

    @Test
    void detachReaderIfOwnerReturnsNullForUnknownJob() {
        // Stale release for an unknown job (no lock/context) must be a no-op.
        assertNull(Env.getCurrentEnv().detachReaderIfOwner("no-such-job-id", "t1"));
    }

    @Test
    void internalHttpUrlUsesHttpWhenBackendTlsDisabled() {
        Env env = Env.getCurrentEnv();
        env.setBackendHttpPort(8040);
        env.setBackendHttpTlsEnabled(false);

        assertEquals("http://127.0.0.1:8040", env.getBackendInternalHttpUrl());
        assertEquals("http://fe-host:8030", env.getInternalHttpUrl("fe-host:8030"));
    }

    @Test
    void internalHttpUrlUsesHttpsWhenBackendTlsEnabled() {
        Env env = Env.getCurrentEnv();
        env.setBackendHttpPort(8040);
        env.setBackendHttpTlsEnabled(true);

        assertEquals("https://127.0.0.1:8040", env.getBackendInternalHttpUrl());
        assertEquals("https://fe-host:8030", env.getInternalHttpUrl("fe-host:8030"));
    }

    @Test
    void exposesHostnameVerificationSetting() {
        Env env = Env.getCurrentEnv();
        env.setBackendHttpSkipHostnameVerification(true);

        assertTrue(env.isBackendHttpSkipHostnameVerification());
    }

    private FetchRecordRequest tvfRequest(String jobId, String taskId) {
        FetchRecordRequest request = new FetchRecordRequest();
        request.setJobId(jobId);
        request.setTaskId(taskId);
        request.setDataSource("POSTGRES");
        request.setConfig(Collections.emptyMap());
        return request;
    }
}
