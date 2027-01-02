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

package org.apache.doris.filesystem.obs;

import org.apache.doris.filesystem.UploadPartResult;
import org.apache.doris.filesystem.spi.RemoteObject;
import org.apache.doris.filesystem.spi.RequestBody;
import org.apache.doris.filesystem.spi.StsCredentials;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.HttpURLConnection;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.URL;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Runs {@link ObsObjStorage} with the real OBS and IAM clients. {@link ObsObjStorageTest} replaces the clients
 * with mocks, and so never reaches the HTTP, XML, and JSON libraries that they use. The server keeps the objects
 * in memory and answers just the requests of these tests.
 */
class ObsObjStorageRequestTest {
    /** The content of each object by "bucket/key", and of each uploaded part by its number. */
    private final ConcurrentSkipListMap<String, byte[]> objects = new ConcurrentSkipListMap<>();
    private HttpServer server;
    private String endpoint;
    private ObsObjStorage storage;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::answer);
        server.start();
        endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        storage = new ObsObjStorage(Map.of(
                "obs.endpoint", endpoint,
                "obs.region", "region",
                "obs.access_key", "ak",
                "obs.secret_key", "sk",
                "use_path_style", "true",
                "OBS_BUCKET", "bucket",
                "OBS_AGENCY_NAME", "agency",
                "OBS_DOMAIN_NAME", "domain")) {
            @Override
            protected String iamEndpoint(String region) {
                return endpoint;
            }
        };
    }

    @AfterEach
    void stop() throws IOException {
        storage.close();
        server.stop(0);
    }

    @Test
    void writesCopiesReadsListsAndDeletes() throws IOException {
        byte[] content = new byte[300_000];
        new Random(0).nextBytes(content);
        storage.putObject("obs://bucket/dir/a b=1.parquet", body(content));
        storage.copyObject("obs://bucket/dir/a b=1.parquet", "obs://bucket/dir/copy");

        Assertions.assertEquals(content.length, storage.headObject("obs://bucket/dir/copy").getSize());
        Assertions.assertArrayEquals(content, read("obs://bucket/dir/copy", 0));
        Assertions.assertArrayEquals(Arrays.copyOfRange(content, 200_000, content.length),
                read("obs://bucket/dir/copy", 200_000));

        List<String> keys = storage.listObjects("obs://bucket/dir/", null).getObjectList().stream()
                .map(RemoteObject::getKey).collect(Collectors.toList());
        Assertions.assertEquals(List.of("dir/a b=1.parquet", "dir/copy"), keys);

        storage.deleteObjectsByKeys("bucket", keys);
        Assertions.assertThrows(FileNotFoundException.class, () -> storage.headObject("obs://bucket/dir/copy"));
    }

    @Test
    void uploadsInParts() throws IOException {
        String path = "obs://bucket/large";
        String uploadId = storage.initiateMultipartUpload(path);
        List<UploadPartResult> parts = List.of(
                storage.uploadPart(path, uploadId, 1, body("first,".getBytes(StandardCharsets.UTF_8))),
                storage.uploadPart(path, uploadId, 2, body("second".getBytes(StandardCharsets.UTF_8))));
        storage.completeMultipartUpload(path, uploadId, parts);
        Assertions.assertEquals("first,second", new String(read(path, 0), StandardCharsets.UTF_8));
    }

    @Test
    void presignedUrlTakesAnUpload() throws IOException {
        URL url = new URL(storage.getPresignedUrl("stage/a b.csv"));
        Assertions.assertTrue(url.getQuery().contains("Signature="), url.toString());
        HttpURLConnection upload = (HttpURLConnection) url.openConnection(Proxy.NO_PROXY);
        upload.setRequestMethod("PUT");
        upload.setDoOutput(true);
        upload.getOutputStream().write("1,2".getBytes(StandardCharsets.UTF_8));
        Assertions.assertEquals(200, upload.getResponseCode());
        Assertions.assertEquals("1,2", new String(read("obs://bucket/stage/a b.csv", 0), StandardCharsets.UTF_8));
    }

    @Test
    void getsTemporaryKeysFromIam() throws IOException {
        StsCredentials credentials = storage.getStsToken();
        Assertions.assertEquals("temporary ak", credentials.getAccessKey());
        Assertions.assertEquals("temporary sk", credentials.getSecretKey());
        Assertions.assertEquals("token", credentials.getSecurityToken());
    }

    private static RequestBody body(byte[] content) {
        return RequestBody.of(new ByteArrayInputStream(content), content.length);
    }

    private byte[] read(String path, long from) throws IOException {
        try (InputStream in = storage.openInputStreamAt(path, from)) {
            return in.readAllBytes();
        }
    }

    private void answer(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath().substring(1);
        String query = String.valueOf(exchange.getRequestURI().getRawQuery());
        byte[] body = exchange.getRequestBody().readAllBytes();
        String text = new String(body, StandardCharsets.UTF_8);
        if (path.equals("v3.0/OS-CREDENTIAL/securitytokens")) {
            boolean complete = text.contains("\"agency_name\":\"agency\"") && text.contains("\"domain_name\":\"domain\"");
            send(exchange, complete ? 201 : 400, "{\"credential\":{\"access\":\"temporary ak\","
                    + "\"secret\":\"temporary sk\",\"securitytoken\":\"token\",\"expires_at\":\"2030-01-01\"}}");
        } else if (!path.contains("/")) {
            send(exchange, 200, query.startsWith("delete") ? delete(path + "/", text) : list(path + "/", query));
        } else if (method.equals("POST") && query.startsWith("uploads")) {
            send(exchange, 200, "<InitiateMultipartUploadResult><UploadId>upload</UploadId>"
                    + "</InitiateMultipartUploadResult>");
        } else if (method.equals("POST")) {
            byte[] first = objects.remove("1");
            byte[] second = objects.remove("2");
            byte[] object = Arrays.copyOf(first, first.length + second.length);
            System.arraycopy(second, 0, object, first.length, second.length);
            objects.put(path, object);
            send(exchange, 200, "<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>large</Key>"
                    + "<ETag>etag</ETag></CompleteMultipartUploadResult>");
        } else if (method.equals("PUT")) {
            String source = exchange.getRequestHeaders().getFirst("x-amz-copy-source");
            Matcher part = Pattern.compile("partNumber=(\\d+)").matcher(query);
            objects.put(part.find() ? part.group(1) : path, source == null ? body : objects.get(decode(source)));
            exchange.getResponseHeaders().add("ETag", "\"etag\"");
            send(exchange, 200, source == null ? "" : "<CopyObjectResult><ETag>etag</ETag></CopyObjectResult>");
        } else if (!objects.containsKey(path)) {
            send(exchange, 404, "");
        } else {
            String range = exchange.getRequestHeaders().getFirst("Range");
            byte[] object = objects.get(path);
            exchange.getResponseHeaders().add("Last-Modified", "Tue, 14 Nov 2023 22:13:20 GMT");
            send(exchange, range == null ? 200 : 206, range == null ? object : Arrays.copyOfRange(object,
                    Integer.parseInt(range.replaceAll("bytes=(\\d+)-.*", "$1")), object.length));
        }
    }

    private String delete(String bucket, String request) {
        Matcher key = Pattern.compile("<Key>(.*?)</Key>").matcher(request);
        while (key.find()) {
            objects.remove(bucket + key.group(1));
        }
        return "<DeleteResult></DeleteResult>";
    }

    private String list(String bucket, String query) {
        String prefix = bucket + decode(query.replaceAll("(.*&)?prefix=([^&]*).*", "$2"));
        StringBuilder list = new StringBuilder("<ListBucketResult><IsTruncated>false</IsTruncated>");
        for (Map.Entry<String, byte[]> object : objects.tailMap(prefix).entrySet()) {
            if (object.getKey().startsWith(prefix)) {
                list.append("<Contents><Key>").append(object.getKey().substring(bucket.length()))
                        .append("</Key><LastModified>2023-11-14T22:13:20.000Z</LastModified><Size>")
                        .append(object.getValue().length).append("</Size></Contents>");
            }
        }
        return list.append("</ListBucketResult>").toString();
    }

    private static String decode(String value) {
        return URLDecoder.decode(value, StandardCharsets.UTF_8);
    }

    private static void send(HttpExchange exchange, int status, String text) throws IOException {
        exchange.getResponseHeaders().add("Content-Type", text.startsWith("{") ? "application/json" : "application/xml");
        send(exchange, status, text.getBytes(StandardCharsets.UTF_8));
    }

    private static void send(HttpExchange exchange, int status, byte[] body) throws IOException {
        try (exchange) {
            if (exchange.getRequestMethod().equals("HEAD")) {
                exchange.getResponseHeaders().add("Content-Length", String.valueOf(body.length));
                exchange.sendResponseHeaders(status, -1);
            } else {
                exchange.sendResponseHeaders(status, body.length == 0 ? -1 : body.length);
                exchange.getResponseBody().write(body);
            }
        }
    }
}
