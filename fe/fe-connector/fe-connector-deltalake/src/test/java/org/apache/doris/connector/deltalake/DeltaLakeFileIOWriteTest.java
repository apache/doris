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

package org.apache.doris.connector.deltalake;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.delta.kernel.defaults.engine.fileio.OutputFile;
import io.delta.kernel.defaults.engine.fileio.PositionOutputStream;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.s3a.AWSBadRequestException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

@Timeout(60)
class DeltaLakeFileIOWriteTest {
    private static final int WRITERS = 4;
    private static final String VERSION = "00000000000000000001.json";

    @TempDir
    Path directory;

    @Test
    void exactlyOneLocalWriterPublishesItsCompleteVersion() throws Exception {
        Path version = directory.resolve(VERSION);
        try (DeltaLakeFileIO io = fileIO(new Configuration())) {
            String winner = race(io.newOutputFile(version.toUri().toString()));
            Assertions.assertEquals(winner + "\n", Files.readString(version));
            io.newOutputFile(version.toString()).writeAtomically(Utils.singletonCloseableIterator("replacement"), true);
            Assertions.assertEquals("replacement\n", Files.readString(version));
            assertNoTempFiles();
        }
    }

    @Test
    void checkpointBecomesVisibleOnlyOnClose() throws Exception {
        Path checkpoint = directory.resolve("checkpoint.parquet");
        try (DeltaLakeFileIO io = fileIO(new Configuration())) {
            OutputFile file = io.newOutputFile(checkpoint.toString());
            Assertions.assertEquals(checkpoint.toString(), file.path());
            try (PositionOutputStream stream = file.create(true)) {
                stream.write(10);
                stream.flush();
                Assertions.assertEquals(1, stream.getPos());
                Assertions.assertFalse(Files.exists(checkpoint));
                stream.write(new byte[] {2, 3, 4}, 1, 2);
                Assertions.assertEquals(3, stream.getPos());
                stream.close();
                Assertions.assertArrayEquals(new byte[] {10, 3, 4}, Files.readAllBytes(checkpoint));
            }
            // Kernel's boolean requests atomic visibility; both forms permit replacing an existing file.
            try (PositionOutputStream stream = file.create(true)) {
                stream.write(8);
                Assertions.assertArrayEquals(new byte[] {10, 3, 4}, Files.readAllBytes(checkpoint));
            }
            try (PositionOutputStream stream = file.create(false)) {
                stream.write(9);
            }
            Assertions.assertArrayEquals(new byte[] {9}, Files.readAllBytes(checkpoint));
            assertNoTempFiles();
        }
    }

    @Test
    void failedCheckpointWriteDiscardsThePartialTempFile() throws Exception {
        Path checkpoint = directory.resolve("checkpoint.parquet");
        Configuration conf = new Configuration();
        conf.setClass("fs.file.impl", FailingWriteFileSystem.class, FileSystem.class);
        try (DeltaLakeFileIO io = fileIO(conf);
                PositionOutputStream stream = io.newOutputFile(checkpoint.toString()).create(true)) {
            IOException failure = Assertions.assertThrows(IOException.class, () -> stream.write(new byte[128 * 1024]));
            Assertions.assertEquals("injected write failure", failure.getMessage());
            Assertions.assertFalse(Files.exists(checkpoint));
            assertNoTempFiles();
        }
        Assertions.assertFalse(Files.exists(checkpoint));
        assertNoTempFiles();
    }

    // Write a prefix to a real local temp file before failing on the same low-level write.
    public static class FailingWriteFileSystem extends RawLocalFileSystem {
        @Override
        protected OutputStream createOutputStreamWithMode(org.apache.hadoop.fs.Path path, boolean append,
                FsPermission permission) throws IOException {
            return new FilterOutputStream(super.createOutputStreamWithMode(path, append, permission)) {
                @Override
                public void write(byte[] bytes, int offset, int length) throws IOException {
                    out.write(bytes, offset, 1);
                    throw new IOException("injected write failure");
                }
            };
        }
    }

    @Test
    void failedActionIteratorPreservesExistingVersion() throws Exception {
        Path version = Files.writeString(directory.resolve(VERSION), "old\n");
        try (DeltaLakeFileIO io = fileIO(new Configuration())) {
            Assertions.assertThrows(IllegalStateException.class,
                    () -> io.newOutputFile(version.toString()).writeAtomically(failingActions(), true));
            Assertions.assertEquals("old\n", Files.readString(version));
            assertNoTempFiles();
        }
    }

    private static CloseableIterator<String> failingActions() {
        return Utils.toCloseableIterator(List.of("first", "second").iterator()).map(line -> {
            if ("second".equals(line)) {
                throw new IllegalStateException("injected iterator failure");
            }
            return line;
        });
    }

    @Test
    void rejectsUnknownSchemeBeforePublishing() throws Exception {
        Configuration conf = new Configuration();
        conf.setClass("fs.unverified.impl", UnverifiedFileSystem.class, FileSystem.class);
        Path source = Files.writeString(directory.resolve("staged"), "row");
        Path version = directory.resolve(VERSION);
        String target = "unverified:" + version.toUri().getRawPath();
        try (DeltaLakeFileIO io = fileIO(conf)) {
            Assertions.assertInstanceOf(UnverifiedFileSystem.class,
                    io.fileSystem(new org.apache.hadoop.fs.Path(target)));
            Assertions.assertThrows(IOException.class,
                    () -> io.newOutputFile(target).writeAtomically(Utils.singletonCloseableIterator("row"), false));
            Assertions.assertThrows(IOException.class, () -> io.copyFileAtomically(source.toString(), target, false));
            Assertions.assertFalse(Files.exists(version));
            assertNoTempFiles();
        }
    }

    // A writable Hadoop FileSystem whose atomic publication semantics Doris does not recognize.
    public static class UnverifiedFileSystem extends RawLocalFileSystem {
        @Override
        public URI getUri() {
            return URI.create("unverified:///");
        }
    }

    @Test
    void copiesStagedBytesAndRespectsOverwrite() throws Exception {
        Path source = directory.resolve("staged").resolve("commit");
        Path destination = directory.resolve(VERSION);
        try (DeltaLakeFileIO io = fileIO(new Configuration())) {
            Assertions.assertTrue(io.mkdirs(source.getParent().toString()));
            byte[] bytes = {0, 13, 10, (byte) 0xff};
            Files.write(source, bytes);
            io.copyFileAtomically(source.toString(), destination.toString(), false);
            Assertions.assertArrayEquals(bytes, Files.readAllBytes(destination));
            Files.write(source, new byte[] {5});
            Assertions.assertThrows(FileAlreadyExistsException.class,
                    () -> io.copyFileAtomically(source.toString(), destination.toString(), false));
            Assertions.assertArrayEquals(bytes, Files.readAllBytes(destination));
            io.copyFileAtomically(source.toString(), destination.toString(), true);
            Assertions.assertArrayEquals(new byte[] {5}, Files.readAllBytes(destination));
            Assertions.assertThrows(IOException.class, () -> io.delete(source.getParent().toString()));
            Assertions.assertTrue(io.delete(source.toString()));
            Assertions.assertFalse(io.delete(source.toString()));
            assertNoTempFiles();
        }
    }

    @Test
    void sdkRetryCanReturn412AfterTheFirstConditionalPutReallyStoredTheObject() throws Exception {
        AtomicReference<byte[]> stored = new AtomicReference<>();
        List<byte[]> bodies = new CopyOnWriteArrayList<>();
        List<String> invocationIds = new CopyOnWriteArrayList<>();
        List<String> attempts = new CopyOnWriteArrayList<>();
        HttpServer server = s3Server(exchange -> {
            if ("GET".equals(exchange.getRequestMethod()) && exchange.getRequestURI().getQuery() != null) {
                sendEmptyListing(exchange);
            } else if ("PUT".equals(exchange.getRequestMethod())
                    && ("/warehouse/_delta_log/" + VERSION).equals(exchange.getRequestURI().getPath())) {
                Assertions.assertEquals("*", exchange.getRequestHeaders().getFirst("If-None-Match"));
                byte[] body = s3Payload(exchange);
                bodies.add(body);
                invocationIds.add(exchange.getRequestHeaders().getFirst("amz-sdk-invocation-id"));
                attempts.add(exchange.getRequestHeaders().getFirst("amz-sdk-request"));
                if (stored.compareAndSet(null, body)) {
                    sendXml(exchange, 503, "<Error><Code>SlowDown</Code></Error>");
                } else {
                    sendXml(exchange, 412, "<Error><Code>PreconditionFailed</Code></Error>");
                }
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        Configuration conf = s3Configuration(server);
        conf.setInt("fs.s3a.retry.limit", 0);
        conf.setInt("fs.s3a.retry.throttle.limit", 0);
        conf.setInt("fs.s3a.attempts.maximum", 1);
        try (var io = fileIO(conf)) {
            // Exactly one API call: the two HTTP requests must come from AWS SDK retry, not a caller loop.
            Assertions.assertThrows(FileAlreadyExistsException.class, () -> io.newOutputFile(
                    "s3a://warehouse/_delta_log/" + VERSION).writeAtomically(
                            Utils.singletonCloseableIterator("committed"), false));
            Assertions.assertEquals(2, bodies.size());
            Assertions.assertArrayEquals(bodies.get(0), bodies.get(1));
            Assertions.assertArrayEquals("committed\n".getBytes(StandardCharsets.UTF_8), stored.get());
            Assertions.assertNotNull(invocationIds.get(0));
            Assertions.assertEquals(invocationIds.get(0), invocationIds.get(1));
            Assertions.assertTrue(attempts.get(0).contains("attempt=1"), attempts.toString());
            Assertions.assertTrue(attempts.get(1).contains("attempt=2"), attempts.toString());
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3a", "s3"})
    void s3aSendsIfNoneMatchAndTranslatesEvery412(String scheme) throws Exception {
        AtomicInteger conditional = new AtomicInteger();
        AtomicInteger conflicts = new AtomicInteger();
        AtomicInteger overwrites = new AtomicInteger();
        AtomicReference<String> object = new AtomicReference<>();
        HttpServer server = s3Server(exchange -> {
            String method = exchange.getRequestMethod();
            if ("GET".equals(method) && exchange.getRequestURI().getQuery() != null) {
                // S3A checks for an existing directory with ListObjectsV2 on an overwrite.
                sendEmptyListing(exchange);
                return;
            }
            if (!"PUT".equals(method)
                    || !("/warehouse/_delta_log/" + VERSION).equals(exchange.getRequestURI().getPath())) {
                exchange.sendResponseHeaders(404, -1);
                return;
            }
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            if ("*".equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                conditional.incrementAndGet();
                if (!object.compareAndSet(null, body)) {
                    conflicts.incrementAndGet();
                    sendXml(exchange, 412, "<Error><Code>PreconditionFailed</Code></Error>");
                    return;
                }
            } else {
                overwrites.incrementAndGet();
                object.set(body);
            }
            exchange.getResponseHeaders().add("ETag", "\"winner\"");
            exchange.sendResponseHeaders(200, -1);
        });
        try (DeltaLakeFileIO io = fileIO(s3Configuration(server))) {
            Assertions.assertEquals("true", io.getConf("fs.s3a.create.conditional.enabled").orElseThrow());
            String version = scheme + "://warehouse/_delta_log/" + VERSION;
            OutputFile file = io.newOutputFile(version);
            String winner = race(file);
            Assertions.assertEquals(WRITERS, conditional.get());
            Assertions.assertEquals(WRITERS - 1, conflicts.get());
            Assertions.assertEquals(0, overwrites.get());
            Assertions.assertTrue(object.get().contains(winner + "\n"));

            file.writeAtomically(Utils.singletonCloseableIterator("replacement"), true);
            String replacement = object.get();
            Assertions.assertTrue(replacement.contains("replacement\n"));
            Assertions.assertThrows(IllegalStateException.class,
                    () -> file.writeAtomically(failingActions(), true));
            // Exercise the same copy operation with a staged stream that fails after its first byte.
            IOException readFailure = new IOException("failed to read staged commit");
            InputStream source = new InputStream() {
                private boolean first = true;

                @Override
                public int read() throws IOException {
                    if (first) {
                        first = false;
                        return 1;
                    }
                    throw readFailure;
                }
            };
            Assertions.assertSame(readFailure, Assertions.assertThrows(IOException.class,
                    () -> new DeltaLakeOutputFile(io, version).copyFrom(source, true)));
            Assertions.assertEquals(1, overwrites.get());
            Assertions.assertEquals(replacement, object.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void s3aTranslatesOnlyConditionalRequestConflictOn409() throws Exception {
        AtomicReference<String> errorCode = new AtomicReference<>("ConditionalRequestConflict");
        AtomicInteger conditionalPuts = new AtomicInteger();
        HttpServer server = s3Server(exchange -> {
            if ("PUT".equals(exchange.getRequestMethod())
                    && "*".equals(exchange.getRequestHeaders().getFirst("If-None-Match"))) {
                exchange.getRequestBody().transferTo(OutputStream.nullOutputStream());
                conditionalPuts.incrementAndGet();
                sendXml(exchange, 409, "<Error><Code>" + errorCode.get() + "</Code></Error>");
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        try (DeltaLakeFileIO io = fileIO(s3Configuration(server))) {
            OutputFile file = io.newOutputFile("s3a://warehouse/_delta_log/" + VERSION);
            FileAlreadyExistsException exists = Assertions.assertThrows(FileAlreadyExistsException.class,
                    () -> file.writeAtomically(Utils.singletonCloseableIterator("row"), false));
            Assertions.assertInstanceOf(AWSBadRequestException.class, exists.getCause());
            errorCode.set("BucketAlreadyExists");
            AWSBadRequestException other = Assertions.assertThrows(AWSBadRequestException.class,
                    () -> file.writeAtomically(Utils.singletonCloseableIterator("row"), false));
            Assertions.assertEquals(409, other.statusCode());
            Assertions.assertEquals("BucketAlreadyExists", other.awsErrorDetails().errorCode());
            Assertions.assertEquals(2, conditionalPuts.get());
        } finally {
            server.stop(0);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"s3a", "s3"})
    void atomicCheckpointUploadsDirectlyAndAbortsOnWriteFailure(String scheme) throws Exception {
        String objectPath = "warehouse/_delta_log/checkpoint.parquet";
        List<String> requests = new CopyOnWriteArrayList<>();
        List<String> published = new CopyOnWriteArrayList<>();
        CountDownLatch partUploaded = new CountDownLatch(1);
        AtomicInteger aborts = new AtomicInteger();
        AtomicInteger completes = new AtomicInteger();
        HttpServer server = s3Server(exchange -> {
            String method = exchange.getRequestMethod();
            URI uri = exchange.getRequestURI();
            String query = uri.getQuery();
            requests.add(uri.toString());
            if ("GET".equals(method) && query != null) {
                sendEmptyListing(exchange);
            } else if (!("/" + objectPath).equals(uri.getPath())) {
                exchange.sendResponseHeaders(404, -1);
            } else if ("POST".equals(method) && query != null && query.startsWith("uploads")) {
                sendXml(exchange, 200, "<InitiateMultipartUploadResult><UploadId>upload-1</UploadId>"
                        + "</InitiateMultipartUploadResult>");
            } else if ("PUT".equals(method) && query != null && query.contains("partNumber=")) {
                exchange.getRequestBody().transferTo(OutputStream.nullOutputStream());
                exchange.getResponseHeaders().add("ETag", "\"part\"");
                exchange.sendResponseHeaders(200, -1);
                partUploaded.countDown();
            } else if ("DELETE".equals(method) && "uploadId=upload-1".equals(query)) {
                aborts.incrementAndGet();
                exchange.sendResponseHeaders(204, -1);
            } else if ("POST".equals(method) && query != null && query.contains("uploadId=")) {
                completes.incrementAndGet();
                sendXml(exchange, 400, "<Error><Code>UnexpectedComplete</Code></Error>");
            } else if ("PUT".equals(method) && query == null) {
                published.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
                exchange.getResponseHeaders().add("ETag", "\"checkpoint\"");
                exchange.sendResponseHeaders(200, -1);
            } else {
                exchange.sendResponseHeaders(404, -1);
            }
        });
        int partSize = 5 * 1024 * 1024;
        Configuration conf = s3Configuration(server);
        conf.setInt("fs.s3a.multipart.size", partSize);
        try (DeltaLakeFileIO io = fileIO(conf)) {
            OutputFile checkpoint = io.newOutputFile(scheme + "://" + objectPath);
            try (PositionOutputStream stream = checkpoint.create(true)) {
                stream.write("checkpoint-data".getBytes(StandardCharsets.UTF_8));
                stream.flush();
                Assertions.assertTrue(published.isEmpty());
            }
            Assertions.assertEquals(1, published.size());
            Assertions.assertTrue(published.get(0).contains("checkpoint-data"));
            try (PositionOutputStream stream = checkpoint.create(true)) {
                stream.write(new byte[partSize]);
                Assertions.assertTrue(partUploaded.await(10, TimeUnit.SECONDS), "multipart upload did not start");
                Assertions.assertThrows(IndexOutOfBoundsException.class, () -> stream.write(new byte[2], 1, 2));
            }
            Assertions.assertEquals(1, aborts.get());
            Assertions.assertEquals(0, completes.get());
            Assertions.assertEquals(1, published.size());
            Assertions.assertTrue(requests.stream().noneMatch(uri -> uri.contains(".tmp")), requests.toString());
        } finally {
            server.stop(0);
        }
    }

    static byte[] s3Payload(HttpExchange exchange) throws IOException {
        byte[] wire = exchange.getRequestBody().readAllBytes();
        String encoding = exchange.getRequestHeaders().getFirst("Content-Encoding");
        if (encoding == null || !encoding.contains("aws-chunked")) {
            return wire;
        }
        ByteArrayOutputStream decoded = new ByteArrayOutputStream();
        int offset = 0;
        while (offset < wire.length) {
            int end = offset;
            while (end + 1 < wire.length && !(wire[end] == '\r' && wire[end + 1] == '\n')) {
                end++;
            }
            int length = Integer.parseInt(new String(wire, offset, end - offset, StandardCharsets.US_ASCII)
                    .split(";", 2)[0], 16);
            if (length == 0) {
                break;
            }
            decoded.write(wire, end + 2, length);
            offset = end + 2 + length + 2;
        }
        return decoded.toByteArray();
    }

    static HttpServer s3Server(HttpHandler handler) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            try (exchange) {
                handler.handle(exchange);
            }
        });
        server.start();
        return server;
    }

    static void sendEmptyListing(HttpExchange exchange) throws IOException {
        sendXml(exchange, 200, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>");
    }

    static void sendXml(HttpExchange exchange, int status, String xml) throws IOException {
        byte[] bytes = xml.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add("Content-Type", "application/xml");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    static Configuration s3Configuration(HttpServer server) {
        Configuration conf = new Configuration();
        conf.set("fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
        conf.set("fs.s3a.endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
        conf.set("fs.s3a.endpoint.region", "us-east-1");
        conf.setBoolean("fs.s3a.path.style.access", true);
        conf.setBoolean("fs.s3a.connection.ssl.enabled", false);
        conf.setInt("fs.s3a.bucket.probe", 0);
        conf.set("fs.s3a.fast.upload.buffer", "array");
        conf.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider");
        conf.set("fs.s3a.access.key", "test");
        conf.set("fs.s3a.secret.key", "test");
        return conf;
    }

    private static String race(OutputFile file) throws Exception {
        ExecutorService writers = Executors.newFixedThreadPool(WRITERS);
        CyclicBarrier start = new CyclicBarrier(WRITERS);
        try {
            List<Future<String>> writes = new ArrayList<>();
            for (int i = 0; i < WRITERS; i++) {
                String line = "writer-" + i;
                writes.add(writers.submit(() -> {
                    start.await();
                    try {
                        file.writeAtomically(Utils.singletonCloseableIterator(line), false);
                        return line;
                    } catch (FileAlreadyExistsException expected) {
                        return null;
                    }
                }));
            }
            List<String> winners = new ArrayList<>();
            for (Future<String> write : writes) {
                String result = write.get();
                if (result != null) {
                    winners.add(result);
                }
            }
            Assertions.assertEquals(1, winners.size(), winners.toString());
            return winners.get(0);
        } finally {
            writers.shutdownNow();
        }
    }

    private static DeltaLakeFileIO fileIO(Configuration conf) {
        return new DeltaLakeFileIO(conf, new RecordingConnectorContext());
    }

    private void assertNoTempFiles() throws IOException {
        try (Stream<Path> files = Files.list(directory)) {
            Assertions.assertFalse(files.anyMatch(path -> path.getFileName().toString().contains(".tmp")));
        }
    }
}
