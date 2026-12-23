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

package org.apache.doris.cdcclient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIOException;
import static org.awaitility.Awaitility.await;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.doris.cdcclient.common.Env;
import org.apache.doris.cdcclient.exception.StreamException;
import org.apache.doris.cdcclient.model.rest.RestResponse;
import org.apache.doris.cdcclient.service.PipelineCoordinator;
import org.apache.doris.job.cdc.request.FetchRecordRequest;
import org.apache.doris.job.cdc.request.JobBaseConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Primary;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

class CdcClientHttpTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HttpClient CLIENT =
            HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private static ConfigurableApplicationContext context;
    private static String baseUrl;

    @BeforeAll
    static void startServer() {
        context =
                new SpringApplication(CdcClientApplication.class, ProbeController.class, StreamCoordinator.class)
                        .run("--server.address=127.0.0.1", "--server.port=0",
                                "--spring.task.execution.pool.core-size=1",
                                "--spring.mvc.async.request-timeout=3s");
        baseUrl = "http://127.0.0.1:" + context.getEnvironment().getProperty("local.server.port");
    }

    @AfterAll
    static void stopServer() {
        if (context != null) {
            context.close();
        }
    }

    @Test
    void preservesRequestAndResponseJson() throws Exception {
        HttpResponse<String> response =
                post("/test/echo", "{\"jobId\":\"9007199254740993\",\"unknown\":true}");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("content-type").orElse(""))
                .contains("application/json");
        JsonNode body = MAPPER.readTree(response.body());
        assertThat(body.path("code").isInt()).isTrue();
        assertThat(body.path("code").asInt()).isZero();
        assertThat(body.path("msg").asText()).isEqualTo("Success");
        assertThat(body.path("data").path("jobId").isTextual()).isTrue();
        assertThat(body.path("data").path("jobId").asText()).isEqualTo("9007199254740993");
    }

    @Test
    void preservesJacksonAnnotationsAndErrorEnvelope() throws Exception {
        HttpResponse<String> response = get("/test/json");
        JsonNode body = MAPPER.readTree(response.body());
        assertThat(body.path("legacy_name").asText()).isEqualTo("cdc");
        assertThat(body.has("hidden")).isFalse();
        JsonNode error = MAPPER.readTree(post("/test/echo", "{").body());
        assertThat(error.path("code").asInt()).isEqualTo(1);
        assertThat(error.path("msg").asText()).isEqualTo("Internal Error");
    }

    @Test
    void exposesTheHealthResponseRequiredByBackend() throws Exception {
        HttpResponse<String> response = get("/actuator/health");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(MAPPER.readTree(response.body()).path("status").asText()).isEqualTo("UP");
    }

    @Test
    void streamsNewlineDelimitedJsonBeforeCleanup() throws Exception {
        StreamCoordinator coordinator = context.getBean(StreamCoordinator.class);
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + "/api/fetchRecordStream"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("{}"))
                .build();
        try {
            var response = CLIENT.send(request, HttpResponse.BodyHandlers.ofLines());
            assertThat(response.statusCode()).isEqualTo(200);
            try (var lines = response.body()) {
                var rows = lines.iterator();
                assertThat(rows.next()).isEqualTo("{\"id\":1}");
                coordinator.resume.countDown();
                assertThat(rows.next()).isEqualTo("{\"id\":2}");
                assertThat(rows.hasNext()).isFalse();
            }
        } finally {
            coordinator.resume.countDown();
        }
    }

    @Test
    void jobTvfStreamsWithBusyMvcWorkerAndRejectsDuplicateRequest() throws Exception {
        var mvc = context.getBean("applicationTaskExecutor", ThreadPoolTaskExecutor.class);
        CountDownLatch resume = new CountDownLatch(1);
        var busy = mvc.submit(() -> resume.await(20, TimeUnit.SECONDS));
        var coordinator = context.getBean(StreamCoordinator.class);
        coordinator.streams.put("active", output -> writeTwoRows(output, resume));
        var request = jobRequest("active");
        try {
            var response = CLIENT.send(request, HttpResponse.BodyHandlers.ofLines());
            assertThat(response.statusCode()).isEqualTo(200);
            try (var lines = response.body()) {
                var rows = lines.iterator();
                assertThat(rows.next()).isEqualTo("{\"id\":1}");
                assertThat(busy.isDone()).isFalse();
                var duplicate = CLIENT.send(request, HttpResponse.BodyHandlers.ofString());
                assertThat(duplicate.statusCode()).isEqualTo(500);
                assertThat(duplicate.body()).contains("CDC task already active");
                resume.countDown();
                assertThat(rows.next()).isEqualTo("{\"id\":2}");
                assertThat(rows.hasNext()).isFalse();
            }
        } finally {
            resume.countDown();
        }
    }

    @Test
    void jobTvfReportsPreparationFailure() throws Exception {
        var response = post("/api/fetchRecordStream", """
                {"jobId":"68168003","taskId":"invalid-meta","dataSource":"POSTGRES",
                 "config":{},"meta":{"splits":[]}}
                """);
        assertThat(response.statusCode()).isEqualTo(500);
        assertThat(response.body()).contains("Invalid meta format: 'splits' array is empty");
    }

    @Test
    void jobTvfTimeoutRemovesWaitingTask() throws Exception {
        var coordinator = context.getBean(StreamCoordinator.class);
        var resources = Env.getCurrentEnv().getCdcResourceManager();
        try (var holder = resources.newSnapshotQuota("holder")) {
            assertThat(holder.tryAcquireReaderSlots(Integer.MAX_VALUE)).isPositive();
            coordinator.streams.put("waiting", output -> {
                try (var quota = resources.newSnapshotQuota("68168004")) {
                    quota.acquireReaderSlots(1, "waiting");
                }
            });
            var response = CLIENT.sendAsync(jobRequest("waiting"), HttpResponse.BodyHandlers.ofString());
            await().atMost(Duration.ofSeconds(2)).untilAsserted(() ->
                    assertThat(coordinator.getTaskStatus("waiting").getFailReason()).contains("reader memory quota"));
            var timeout = response.get(10, TimeUnit.SECONDS);
            assertThat(timeout.statusCode()).isGreaterThanOrEqualTo(500);
            assertThat(timeout.body()).contains("Waiting for CDC snapshot reader memory quota");
            await().atMost(Duration.ofSeconds(2)).until(() -> !resources.isWaitingForSnapshot("waiting"));
            assertThat(coordinator.getTaskStatus("waiting").getFailReason()).isEmpty();
        }

        // A timed-out request must not keep the task id registered.
        coordinator.streams.put("waiting", output -> {});
        await().atMost(Duration.ofSeconds(3)).until(() -> {
            var retry = CLIENT.send(jobRequest("waiting"), HttpResponse.BodyHandlers.ofString());
            if (retry.statusCode() == 500 && retry.body().contains("CDC task already active")) {
                return false;
            }
            assertThat(retry.statusCode()).isEqualTo(200);
            assertThat(retry.body()).isEmpty();
            return true;
        });
    }

    @Test
    void jobTvfStopsWritingAfterClientDisconnects() throws Exception {
        var coordinator = context.getBean(StreamCoordinator.class);
        CountDownLatch disconnected = new CountDownLatch(1);
        CountDownLatch stopped = new CountDownLatch(1);
        coordinator.streams.put("disconnect", output -> {
            output.write('1');
            output.flush();
            try {
                if (disconnected.await(10, TimeUnit.SECONDS)) {
                    // A small write may fit in the socket buffer even after the client closed.
                    byte[] chunk = new byte[8192];
                    for (int i = 0; i < 1024; i++) {
                        output.write(chunk);
                    }
                    output.flush();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                stopped.countDown();
                throw new StreamException(e);
            } catch (IOException e) {
                stopped.countDown();
                throw e;
            }
        });
        var response = CLIENT.send(jobRequest("disconnect"), HttpResponse.BodyHandlers.ofInputStream());
        try (var input = response.body()) {
            assertThat(input.read()).isEqualTo((int) '1');
        } finally {
            disconnected.countDown();
        }
        assertThat(stopped.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void jobTvfInitialSubmitFailureReportsSqlStateWithoutConnectionDetails() throws Exception {
        var coordinator = context.getBean(StreamCoordinator.class);
        coordinator.streams.put("submit-failed", output -> {
            var submit = java.util.concurrent.CompletableFuture.failedFuture(
                    new java.sql.SQLException("connection failed, password=secret", "08006"));
            try {
                submit.get();
            } catch (Exception failure) {
                throw new StreamException(failure);
            }
        });
        var response = CLIENT.send(jobRequest("submit-failed"), HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(500);
        assertThat(response.body()).contains("submit-failed", "SQLState=08006").doesNotContain("secret");
    }

    @Test
    void jobTvfFailureAfterFlushDoesNotReturnNormalEof() throws Exception {
        var coordinator = context.getBean(StreamCoordinator.class);
        coordinator.streams.put("failed", output -> {
            output.write('1');
            output.flush();
            throw new StreamException("stream failed after first byte");
        });
        var response = CLIENT.send(jobRequest("failed"), HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);
        try (var input = response.body()) {
            assertThat(input.read()).isEqualTo((int) '1');
            assertThatIOException().isThrownBy(input::readAllBytes);
        }
    }

    private HttpRequest jobRequest(String taskId) {
        return HttpRequest.newBuilder(URI.create(baseUrl + "/api/fetchRecordStream"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString("""
                        {"jobId":"68168004","taskId":"%s","meta":{"splits":[]}}
                        """.formatted(taskId)))
                .build();
    }

    @Primary
    static class StreamCoordinator extends PipelineCoordinator {
        final CountDownLatch resume = new CountDownLatch(1);
        final Map<String, StreamingResponseBody> streams = new ConcurrentHashMap<>();

        StreamCoordinator() {
            super(1);
        }

        @Override
        public StreamingResponseBody fetchRecordStream(FetchRecordRequest request) {
            return output -> writeTwoRows(output, resume);
        }

        @Override
        protected void streamJobTvf(FetchRecordRequest request, OutputStream output) {
            StreamingResponseBody stream = streams.get(request.getTaskId());
            if (stream == null) {
                super.streamJobTvf(request, output);
                return;
            }
            try {
                stream.writeTo(output);
            } catch (IOException e) {
                throw new StreamException(e);
            }
        }
    }

    private static void writeTwoRows(OutputStream output, CountDownLatch resume) throws IOException {
        output.write("{\"id\":1}\n".getBytes(StandardCharsets.UTF_8));
        output.flush();
        try {
            if (!resume.await(20, TimeUnit.SECONDS)) {
                throw new IOException("First row was not received before cleanup");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException(e);
        }
        output.write("{\"id\":2}\n".getBytes(StandardCharsets.UTF_8));
    }

    private HttpResponse<String> get(String path) throws Exception {
        return CLIENT.send(
                HttpRequest.newBuilder(URI.create(baseUrl + path))
                        .timeout(Duration.ofSeconds(10))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        return CLIENT.send(
                HttpRequest.newBuilder(URI.create(baseUrl + path))
                        .timeout(Duration.ofSeconds(10))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(body))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @RestController
    static class ProbeController {
        @PostMapping("/test/echo")
        RestResponse<JobBaseConfig> echo(@RequestBody JobBaseConfig request) {
            return RestResponse.success(request);
        }

        @GetMapping("/test/json")
        LegacyJson json() {
            return new LegacyJson();
        }
    }

    static class LegacyJson {
        @JsonProperty("legacy_name")
        public String getName() {
            return "cdc";
        }

        @JsonIgnore
        public String getHidden() {
            return "hidden";
        }
    }
}
