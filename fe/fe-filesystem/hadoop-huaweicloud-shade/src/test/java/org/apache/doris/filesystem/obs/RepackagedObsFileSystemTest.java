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

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Uses the repackaged jar as its users do, through Hadoop's FileSystem. The server keeps the objects in memory
 * and answers just the requests that OBSFileSystem sends in this test.
 */
public class RepackagedObsFileSystemTest {
    /** The content of each object by "bucket/key". */
    private final ConcurrentSkipListMap<String, byte[]> objects = new ConcurrentSkipListMap<>();
    private HttpServer server;

    @BeforeEach
    public void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", this::answer);
        server.start();
    }

    @AfterEach
    public void stopServer() {
        server.stop(0);
    }

    @Test
    public void writesReadsRenamesAndDeletes(@TempDir File buffer) throws Exception {
        byte[] content = new byte[300_000];
        new Random(0).nextBytes(content);
        try (FileSystem fs = FileSystem.newInstance(URI.create("obs://bucket/"), configuration(buffer))) {
            // With more than three files, a rename deletes the old objects in one request.
            for (int i = 0; i < 4; i++) {
                try (OutputStream out = fs.create(new Path("/table/a b=1/" + i + ".parquet"))) {
                    out.write(content);
                }
            }
            Assertions.assertTrue(fs.rename(new Path("/table"), new Path("/renamed")));
            Assertions.assertFalse(fs.exists(new Path("/table")));

            FileStatus[] files = fs.listStatus(new Path("/renamed/a b=1"));
            Assertions.assertEquals(4, files.length);
            Assertions.assertEquals(content.length, files[3].getLen());
            try (FSDataInputStream in = fs.open(files[3].getPath())) {
                Assertions.assertArrayEquals(content, in.readAllBytes());
                byte[] part = new byte[100];
                in.readFully(200_000, part);
                Assertions.assertArrayEquals(Arrays.copyOfRange(content, 200_000, 200_100), part);
            }

            Assertions.assertTrue(fs.delete(new Path("/renamed"), true));
            Assertions.assertFalse(fs.exists(files[3].getPath()));
        }
    }

    private Configuration configuration(File buffer) {
        Configuration configuration = new Configuration();
        configuration.set("fs.obs.impl", "org.apache.hadoop.fs.obs.OBSFileSystem");
        configuration.set("fs.obs.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
        configuration.set("fs.obs.access.key", "ak");
        configuration.set("fs.obs.secret.key", "sk");
        configuration.set("fs.obs.buffer.dir", buffer.getPath());
        return configuration;
    }

    private void answer(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath().substring(1);
        byte[] body = exchange.getRequestBody().readAllBytes();
        byte[] object = objects.get(path);
        if (!path.contains("/")) {
            send(exchange, 200, answerForBucket(exchange, path + "/", new String(body, StandardCharsets.UTF_8)));
        } else if (exchange.getRequestMethod().equals("PUT")) {
            String source = exchange.getRequestHeaders().getFirst("x-amz-copy-source");
            objects.put(path, source == null ? body : objects.get(decode(source)));
            send(exchange, 200, source == null ? "" : "<CopyObjectResult><ETag>etag</ETag></CopyObjectResult>");
        } else if (object == null) {
            send(exchange, 404, "");
        } else {
            exchange.getResponseHeaders().add("Last-Modified", "Tue, 14 Nov 2023 22:13:20 GMT");
            String range = exchange.getRequestHeaders().getFirst("Range");
            if (range == null) {
                send(exchange, 200, object);
            } else {
                String[] bounds = range.substring("bytes=".length()).split("-");
                int end = Math.min(object.length, Integer.parseInt(bounds[1]) + 1);
                send(exchange, 206, Arrays.copyOfRange(object, Integer.parseInt(bounds[0]), end));
            }
        }
    }

    private String answerForBucket(HttpExchange exchange, String bucket, String body) {
        String query = exchange.getRequestURI().getRawQuery();
        if (query == null) {
            return "";
        }
        if (query.startsWith("delete")) {
            Matcher key = Pattern.compile("<Key>(.*?)</Key>").matcher(body);
            while (key.find()) {
                objects.remove(bucket + key.group(1));
            }
            return "<DeleteResult></DeleteResult>";
        }
        Matcher prefix = Pattern.compile("prefix=([^&]*)").matcher(query);
        String start = bucket + (prefix.find() ? decode(prefix.group(1)) : "");
        StringBuilder list = new StringBuilder("<ListBucketResult><IsTruncated>false</IsTruncated>");
        for (Map.Entry<String, byte[]> object : objects.tailMap(start).entrySet()) {
            if (object.getKey().startsWith(start)) {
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

    private static void send(HttpExchange exchange, int status, String xml) throws IOException {
        exchange.getResponseHeaders().add("Content-Type", "application/xml");
        send(exchange, status, xml.getBytes(StandardCharsets.UTF_8));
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
