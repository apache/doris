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

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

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
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.StreamingResponseBody;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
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
                        .run("--server.address=127.0.0.1", "--server.port=0");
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

    @Primary
    static class StreamCoordinator extends PipelineCoordinator {
        final CountDownLatch resume = new CountDownLatch(1);

        StreamCoordinator() {
            super(1);
        }

        @Override
        public StreamingResponseBody fetchRecordStream(FetchRecordRequest request) {
            return output -> {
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
            };
        }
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
