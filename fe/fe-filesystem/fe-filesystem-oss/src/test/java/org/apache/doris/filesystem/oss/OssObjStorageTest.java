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

package org.apache.doris.filesystem.oss;

import org.apache.doris.filesystem.FileEntry;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.spi.ObjectListOptions;
import org.apache.doris.filesystem.spi.RemoteObject;
import org.apache.doris.filesystem.spi.RemoteObjects;
import org.apache.doris.filesystem.spi.RequestBody;
import org.apache.doris.foundation.fs.ObjectStorageEndpoint;

import com.aliyun.oss.OSS;
import com.aliyun.oss.OSSClient;
import com.aliyun.oss.common.auth.Credentials;
import com.aliyun.oss.common.auth.CredentialsProvider;
import com.aliyun.oss.model.CopyObjectRequest;
import com.aliyun.oss.model.DeleteObjectsRequest;
import com.aliyun.oss.model.DeleteObjectsResult;
import com.aliyun.oss.model.GeneratePresignedUrlRequest;
import com.aliyun.oss.model.ListObjectsRequest;
import com.aliyun.oss.model.OSSObjectSummary;
import com.aliyun.oss.model.ObjectListing;
import com.aliyun.oss.model.ObjectMetadata;
import com.aliyun.oss.model.PutObjectRequest;
import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Unit tests for {@link OssObjStorage}.
 *
 * <p>Cloud calls are replaced with mocks; no real OSS credentials are required.
 */
class OssObjStorageTest {

    @Test
    void legacyAuthorityListsPartitionFilesWithTheConfiguredClient() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        String key = "partition=a+b/file%2Fname#x.parquet";
        OSSObjectSummary summary = new OSSObjectSummary();
        summary.setKey(key);
        summary.setSize(12L);
        summary.setLastModified(new Date(123L));
        ObjectListing listing = new ObjectListing();
        listing.setObjectSummaries(List.of(summary));
        Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class))).thenReturn(listing);
        String prefix = "oss://my-bucket.oss-cn-hangzhou.aliyuncs.com/";
        try (OssFileSystem fs = new OssFileSystem(new TestableOssObjStorage(buildBasicProps(), mockOss))) {
            List<FileEntry> files = fs.listFiles(Location.of(prefix + "partition=a+b/"));
            Assertions.assertEquals(1, files.size());
            Assertions.assertEquals(prefix + key, files.get(0).location().uri());
        }
        ArgumentCaptor<ListObjectsRequest> request = ArgumentCaptor.forClass(ListObjectsRequest.class);
        Mockito.verify(mockOss).listObjects(request.capture());
        Assertions.assertEquals("my-bucket", request.getValue().getBucketName());
        Assertions.assertEquals("partition=a+b/", request.getValue().getPrefix());
    }

    @Test
    void getPresignedUrl_returnsSignedUrlFromOssClient() throws Exception {
        String expectedUrl = "https://my-bucket.oss-cn-hangzhou.aliyuncs.com/stage/f1?sig=abc";
        OSS mockOss = Mockito.mock(OSS.class);
        Mockito.when(mockOss.generatePresignedUrl(Mockito.any(GeneratePresignedUrlRequest.class)))
                .thenReturn(new URL(expectedUrl));

        Map<String, String> props = buildBasicProps();
        OssObjStorage storage = new TestableOssObjStorage(props, mockOss);

        String result = storage.getPresignedUrl("stage/f1");

        Assertions.assertEquals(expectedUrl, result);
        ArgumentCaptor<GeneratePresignedUrlRequest> captor =
                ArgumentCaptor.forClass(GeneratePresignedUrlRequest.class);
        Mockito.verify(mockOss).generatePresignedUrl(captor.capture());
        Assertions.assertEquals("my-bucket", captor.getValue().getBucketName());
        Assertions.assertEquals("stage/f1", captor.getValue().getKey());
    }

    @Test
    void isUsePathStyle_reflectsConfiguredProperty() {
        Map<String, String> props = buildBasicProps();
        props.put("use_path_style", "true");
        Assertions.assertTrue(new OssObjStorage(props).isUsePathStyle());
        Assertions.assertFalse(new OssObjStorage(buildBasicProps()).isUsePathStyle());
    }

    @Test
    void resolvePathStyle_fallsBackForNonDnsBucketNames() {
        // Explicit use_path_style=true always wins.
        Map<String, String> explicit = buildBasicProps();
        explicit.put("use_path_style", "true");
        OssObjStorage explicitStorage = new OssObjStorage(explicit);
        Assertions.assertTrue(explicitStorage.resolvePathStyle("my-bucket"));

        OssObjStorage storage = new OssObjStorage(buildBasicProps());
        // DNS-compatible bucket name -> virtual-hosted style.
        Assertions.assertFalse(storage.resolvePathStyle("my-bucket"));
        // Underscore (and other non-DNS-safe names) cannot be virtual-hosted -> path-style,
        // mirroring the legacy AWS-SDK auto-fallback so such buckets keep working.
        Assertions.assertTrue(storage.resolvePathStyle("useless_bucket"));
        Assertions.assertTrue(storage.resolvePathStyle("Upper_Case"));
        // No bucket known yet -> leave addressing at the default (virtual-hosted).
        Assertions.assertFalse(storage.resolvePathStyle(""));
        Assertions.assertFalse(storage.resolvePathStyle(null));
    }

    @Test
    void getPresignedUrl_missingBucketThrowsIOException() {
        OSS mockOss = Mockito.mock(OSS.class);
        Map<String, String> props = new HashMap<>();
        props.put("AWS_ENDPOINT", "https://oss.aliyuncs.com");
        props.put("OSS_ACCESS_KEY", "ak");
        props.put("OSS_SECRET_KEY", "sk");
        props.put("OSS_REGION", "cn-hangzhou");
        // no bucket

        OssObjStorage storage = new TestableOssObjStorage(props, mockOss);

        Assertions.assertThrows(IOException.class, () -> storage.getPresignedUrl("some/key"),
                "Should throw when bucket is missing");
    }

    @Test
    void getPresignedUrl_expiryInFuture() throws Exception {
        long beforeMs = System.currentTimeMillis();
        OSS mockOss = Mockito.mock(OSS.class);
        Mockito.when(mockOss.generatePresignedUrl(Mockito.any(GeneratePresignedUrlRequest.class)))
                .thenAnswer(inv -> {
                    GeneratePresignedUrlRequest req = inv.getArgument(0);
                    Assertions.assertTrue(req.getExpiration().getTime() > beforeMs,
                            "Expiry must be in the future");
                    long diffSec = (req.getExpiration().getTime() - beforeMs) / 1000;
                    Assertions.assertTrue(diffSec >= 3500 && diffSec <= 3700,
                            "Expiry diff should be ~3600s, was " + diffSec);
                    return new URL("https://bucket.oss.aliyuncs.com/key?sig=x");
                });

        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);
        storage.getPresignedUrl("key");
    }

    @Test
    void getClient_returnsOssClient() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        Assertions.assertSame(mockOss, storage.getClient());
    }

    @ParameterizedTest
    @CsvSource({
            ", oss-cn-hangzhou.aliyuncs.com, http://oss-cn-hangzhou.aliyuncs.com",
            "https, oss-cn-hangzhou.aliyuncs.com, https://oss-cn-hangzhou.aliyuncs.com",
            "https, http://oss-cn-hangzhou.aliyuncs.com, http://oss-cn-hangzhou.aliyuncs.com"
    })
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    void getClient_resolvesEndpoint(String publishedScheme, String endpoint, String expected) throws Exception {
        String key = ObjectStorageEndpoint.DEFAULT_SCHEME_PROPERTY;
        String previous = System.getProperty(key);
        try {
            if (publishedScheme == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, publishedScheme);
            }
            Map<String, String> props = buildBasicProps();
            props.put("OSS_ENDPOINT", endpoint);
            try (OssObjStorage storage = new OssObjStorage(props)) {
                OSSClient client = (OSSClient) storage.getClient();
                Assertions.assertEquals(expected, client.getEndpoint().toString());
            }
        } finally {
            if (previous == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, previous);
            }
        }
    }

    @Test
    void buildOssClient_usesOssEnvironmentChainWithAnonymousFallbackWhenKeysAbsent() throws Exception {
        Map<String, String> env = new HashMap<>();
        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);
        InspectableOssObjStorage storage = new InspectableOssObjStorage(
                Map.of("OSS_ENDPOINT", "https://oss-cn-hongkong-internal.aliyuncs.com"), provider);

        OSSClient client = (OSSClient) storage.createClient();
        try {
            Assertions.assertSame(provider, client.getCredentialsProvider());
            Assertions.assertEquals("", client.getCredentialsProvider().getCredentials().getAccessKeyId());

            env.put("OSS_ACCESS_KEY_ID", "env-ak");
            env.put("OSS_ACCESS_KEY_SECRET", "env-sk");
            env.put("OSS_SESSION_TOKEN", "env-token");
            Credentials resolved = client.getCredentialsProvider().getCredentials();
            Assertions.assertEquals("env-ak", resolved.getAccessKeyId());
            Assertions.assertEquals("env-sk", resolved.getSecretAccessKey());
            Assertions.assertEquals("env-token", resolved.getSecurityToken());
        } finally {
            client.shutdown();
        }
    }

    @Test
    void buildOssClient_explicitCredentialsTakePrecedenceOverEnvironment() throws Exception {
        Map<String, String> props = new HashMap<>();
        props.put("OSS_ENDPOINT", "https://oss-cn-beijing.aliyuncs.com");
        props.put("OSS_ACCESS_KEY", "explicit-ak");
        props.put("OSS_SECRET_KEY", "explicit-sk");
        InspectableOssObjStorage storage = new InspectableOssObjStorage(
                props, failIfConsulted("Explicit credentials must not consult the environment"));

        OSSClient client = (OSSClient) storage.createClient();
        try {
            Credentials resolved = client.getCredentialsProvider().getCredentials();
            Assertions.assertEquals("explicit-ak", resolved.getAccessKeyId());
            Assertions.assertEquals("explicit-sk", resolved.getSecretAccessKey());
            Assertions.assertFalse(resolved.useSecurityToken());
        } finally {
            client.shutdown();
        }
    }

    @Test
    void headObject_sendsSignedHeadersWithEnvironmentCredentialsAndOmitsThemWhenMissing() throws Exception {
        List<Headers> capturedHeaders = Collections.synchronizedList(new ArrayList<>());
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            Headers copy = new Headers();
            exchange.getRequestHeaders().forEach(copy::put);
            capturedHeaders.add(copy);
            exchange.getResponseHeaders().add("ETag", "\"etag-1\"");
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort();
        try {
            Map<String, String> env = new HashMap<>();
            env.put("OSS_ACCESS_KEY_ID", "env-ak");
            env.put("OSS_ACCESS_KEY_SECRET", "env-sk");
            env.put("OSS_SESSION_TOKEN", "env-token");
            OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);

            Map<String, String> ambientProps = Map.of(
                    "OSS_ENDPOINT", endpoint,
                    "OSS_REGION", "cn-beijing",
                    "use_path_style", "true");
            try (OssObjStorage storage = new OssObjStorage(OssFileSystemProperties.of(ambientProps), provider)) {
                storage.headObject("oss://my-bucket/incoming/orders.csv");
                Headers signed = capturedHeaders.get(0);
                Assertions.assertNotNull(signed.getFirst("Authorization"));
                Assertions.assertTrue(signed.getFirst("Authorization").contains("env-ak"),
                        signed.getFirst("Authorization"));
                Assertions.assertEquals("env-token", signed.getFirst("x-oss-security-token"));

                env.remove("OSS_ACCESS_KEY_SECRET");
                storage.headObject("oss://my-bucket/incoming/orders.csv");
                Headers partial = capturedHeaders.get(1);
                Assertions.assertNull(partial.getFirst("Authorization"));
                Assertions.assertNull(partial.getFirst("x-oss-security-token"));
            }
        } finally {
            server.stop(0);
        }
    }

    @Test
    void getPresignedUrl_usesEnvironmentCredentialsAndThrowsIOExceptionWhenMissing() throws Exception {
        Map<String, String> env = new HashMap<>();
        OssEnvironmentCredentialsProvider provider = new OssEnvironmentCredentialsProvider(env::get);
        Map<String, String> props = Map.of(
                "OSS_ENDPOINT", "https://oss-cn-beijing.aliyuncs.com",
                "OSS_BUCKET", "my-bucket");

        try (OssObjStorage storage = new OssObjStorage(OssFileSystemProperties.of(props), provider)) {
            IOException ex = Assertions.assertThrows(IOException.class,
                    () -> storage.getPresignedUrl("stage/file.csv"));
            Assertions.assertTrue(ex.getMessage().contains("no OSS credentials configured"), ex.getMessage());

            env.put("OSS_ACCESS_KEY_ID", "env-ak");
            env.put("OSS_ACCESS_KEY_SECRET", "env-sk");
            env.put("OSS_SESSION_TOKEN", "env-token");
            String url = storage.getPresignedUrl("stage/file.csv");
            Assertions.assertTrue(url.contains("OSSAccessKeyId=env-ak"), url);
            Assertions.assertTrue(url.contains("security-token=env-token"), url);
            Assertions.assertTrue(url.contains("Signature="), url);
        }
    }

    private static CredentialsProvider failIfConsulted(String message) {
        return new CredentialsProvider() {
            @Override
            public void setCredentials(Credentials credentials) {
            }

            @Override
            public Credentials getCredentials() {
                throw new AssertionError(message);
            }
        };
    }

    @Test
    void listObjects_acceptsLegacyBucketEndpointWithoutDecodingKeys() throws Exception {
        // HMS retains the original table location even when BE receives a normalized write path.
        String key = "warehouse/pt=a%2Fb%252Fc+value/";
        for (String scheme : List.of("oss", "s3", "s3a")) {
            for (boolean pathStyle : List.of(false, true)) {
                OSS mockOss = Mockito.mock(OSS.class);
                Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class)))
                        .thenReturn(new ObjectListing());
                Map<String, String> props = buildBasicProps();
                props.put("use_path_style", Boolean.toString(pathStyle));
                OssObjStorage storage = new TestableOssObjStorage(props, mockOss);

                storage.listObjects(scheme + "://my-bucket.oss-cn-hangzhou.aliyuncs.com/" + key, null);

                ArgumentCaptor<ListObjectsRequest> captor = ArgumentCaptor.forClass(ListObjectsRequest.class);
                Mockito.verify(mockOss).listObjects(captor.capture());
                Assertions.assertEquals("my-bucket", captor.getValue().getBucketName());
                Assertions.assertEquals(key, captor.getValue().getPrefix());
            }
        }
    }

    @Test
    void headObject_acceptsBucketEndpointAndBucketRoot() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        Mockito.when(mockOss.getObjectMetadata(Mockito.anyString(), Mockito.anyString()))
                .thenReturn(new ObjectMetadata());
        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        storage.headObject("oss://my-bucket.custom-endpoint.example.com/dir/a%2Fb+file");
        storage.headObject("oss://my-bucket.oss-cn-hangzhou.aliyuncs.com");

        Mockito.verify(mockOss).getObjectMetadata("my-bucket", "dir/a%2Fb+file");
        Mockito.verify(mockOss).getObjectMetadata("my-bucket", "");
    }

    @Test
    void deleteFiles_usesSameBucketParsingAsObjectRequests() throws Exception {
        // Batch deletion extracts buckets in the shared filesystem, bypassing URI-based SDK methods.
        OSS mockOss = Mockito.mock(OSS.class);
        Mockito.when(mockOss.deleteObjects(Mockito.any(DeleteObjectsRequest.class)))
                .thenReturn(new DeleteObjectsResult(Collections.emptyList()));
        OssFileSystem filesystem = new OssFileSystem(new TestableOssObjStorage(buildBasicProps(), mockOss));

        filesystem.deleteFiles(List.of(
                Location.of("oss://my-bucket.oss-cn-hangzhou.aliyuncs.com/dir/a%2Fb"),
                Location.of("s3://my-bucket/dir/c+d")));

        ArgumentCaptor<DeleteObjectsRequest> captor = ArgumentCaptor.forClass(DeleteObjectsRequest.class);
        Mockito.verify(mockOss).deleteObjects(captor.capture());
        Assertions.assertEquals("my-bucket", captor.getValue().getBucketName());
        Assertions.assertEquals(List.of("dir/a%2Fb", "dir/c+d"), captor.getValue().getKeys());
    }

    @Test
    void writeCopyAndDelete_acceptLegacyAuthorities() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);
        String source = "oss://my-bucket.oss-cn-hangzhou.aliyuncs.com/dir/a%2Fb";
        String target = "s3://other-bucket.oss-cn-hangzhou.aliyuncs.com/dir/a+b";

        storage.putObject(source, RequestBody.of(new ByteArrayInputStream(new byte[] {1}), 1));
        storage.copyObject(source, target);
        storage.deleteObject(source);

        ArgumentCaptor<PutObjectRequest> put = ArgumentCaptor.forClass(PutObjectRequest.class);
        Mockito.verify(mockOss).putObject(put.capture());
        Assertions.assertEquals("my-bucket", put.getValue().getBucketName());
        Assertions.assertEquals("dir/a%2Fb", put.getValue().getKey());
        ArgumentCaptor<CopyObjectRequest> copy = ArgumentCaptor.forClass(CopyObjectRequest.class);
        Mockito.verify(mockOss).copyObject(copy.capture());
        Assertions.assertEquals("my-bucket", copy.getValue().getSourceBucketName());
        Assertions.assertEquals("dir/a%2Fb", copy.getValue().getSourceKey());
        Assertions.assertEquals("other-bucket", copy.getValue().getDestinationBucketName());
        Assertions.assertEquals("dir/a+b", copy.getValue().getDestinationKey());
        Mockito.verify(mockOss).deleteObject("my-bucket", "dir/a%2Fb");
    }

    @Test
    void recursiveDelete_usesNormalizedBucketForBatchRequest() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        OSSObjectSummary summary = new OSSObjectSummary();
        summary.setKey("dir/pt=a%2Fb/file");
        ObjectListing listing = new ObjectListing();
        listing.setObjectSummaries(List.of(summary));
        Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class))).thenReturn(listing);
        Mockito.when(mockOss.deleteObjects(Mockito.any(DeleteObjectsRequest.class)))
                .thenReturn(new DeleteObjectsResult(Collections.emptyList()));
        OssFileSystem filesystem = new OssFileSystem(new TestableOssObjStorage(buildBasicProps(), mockOss));

        filesystem.delete(Location.of("oss://my-bucket.oss-cn-hangzhou.aliyuncs.com/dir/"), true);

        ArgumentCaptor<DeleteObjectsRequest> captor = ArgumentCaptor.forClass(DeleteObjectsRequest.class);
        Mockito.verify(mockOss).deleteObjects(captor.capture());
        Assertions.assertEquals("my-bucket", captor.getValue().getBucketName());
        Assertions.assertEquals(List.of("dir/pt=a%2Fb/file"), captor.getValue().getKeys());
    }

    @Test
    void headObject_keepsPathStyleHttpBucketAndRejectsUnsupportedSchemes() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        Mockito.when(mockOss.getObjectMetadata(Mockito.anyString(), Mockito.anyString()))
                .thenReturn(new ObjectMetadata());
        Map<String, String> props = buildBasicProps();
        props.put("use_path_style", "true");
        OssObjStorage storage = new TestableOssObjStorage(props, mockOss);

        storage.headObject("https://oss-cn-hangzhou.aliyuncs.com/my-bucket/dir/a%2Fb");

        Mockito.verify(mockOss).getObjectMetadata("my-bucket", "dir/a%2Fb");
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> storage.headObject("cos://my-bucket.endpoint.example.com/key"));
        Mockito.verifyNoMoreInteractions(mockOss);
    }

    @Test
    void listObjects_usesOssNativeClientAndMapsResult() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        OSSObjectSummary summary = new OSSObjectSummary();
        summary.setKey("stage/f1.parquet");
        summary.setETag("etag-1");
        summary.setSize(12L);
        summary.setLastModified(new Date(123456789L));
        ObjectListing listing = new ObjectListing();
        listing.setObjectSummaries(Collections.singletonList(summary));
        listing.setTruncated(true);
        listing.setNextMarker("next-marker");
        Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class)))
                .thenReturn(listing);

        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        RemoteObjects result = storage.listObjects("oss://my-bucket/stage/", "marker-1");

        Assertions.assertTrue(result.isTruncated());
        Assertions.assertEquals("next-marker", result.getContinuationToken());
        RemoteObject file = result.getObjectList().get(0);
        Assertions.assertEquals("stage/f1.parquet", file.getKey());
        Assertions.assertEquals("f1.parquet", file.getRelativePath());
        Assertions.assertEquals("etag-1", file.getEtag());
        Assertions.assertEquals(12L, file.getSize());
        Assertions.assertEquals(123456789L, file.getModificationTime());
        ArgumentCaptor<ListObjectsRequest> captor = ArgumentCaptor.forClass(ListObjectsRequest.class);
        Mockito.verify(mockOss).listObjects(captor.capture());
        Assertions.assertEquals("my-bucket", captor.getValue().getBucketName());
        Assertions.assertEquals("stage/", captor.getValue().getPrefix());
        Assertions.assertEquals("marker-1", captor.getValue().getMarker());
    }

    @Test
    void listObjects_truncatedWithoutNextMarker_fallsBackToLastKey() throws Exception {
        // OSS only fills NextMarker when a delimiter is set; a delimiter-less (recursive)
        // truncated page returns a null/blank marker. The fallback must resume from the last
        // returned key, otherwise recursive list/delete/rename silently stop after page 1.
        OSS mockOss = Mockito.mock(OSS.class);
        OSSObjectSummary s1 = new OSSObjectSummary();
        s1.setKey("stage/a.parquet");
        OSSObjectSummary s2 = new OSSObjectSummary();
        s2.setKey("stage/b.parquet");
        ObjectListing listing = new ObjectListing();
        listing.setObjectSummaries(List.of(s1, s2));
        listing.setTruncated(true);
        listing.setNextMarker(null);
        Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class))).thenReturn(listing);

        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);
        RemoteObjects result = storage.listObjects("oss://my-bucket/stage/", null);

        Assertions.assertTrue(result.isTruncated());
        Assertions.assertEquals("stage/b.parquet", result.getContinuationToken(),
                "Truncated page with blank NextMarker must fall back to the last object key");
    }

    @Test
    void listObjects_truncatedButNoResolvableMarker_throwsInsteadOfLooping() {
        // A truncated page with a blank NextMarker AND no keys/common-prefixes leaves no cursor to
        // resume from. Returning a null marker with truncated=true would make the paginating caller
        // re-list from the start forever. Fail loudly instead of silently looping.
        OSS mockOss = Mockito.mock(OSS.class);
        ObjectListing listing = new ObjectListing();
        listing.setObjectSummaries(Collections.emptyList());
        listing.setTruncated(true);
        listing.setNextMarker(null);
        Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class))).thenReturn(listing);

        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        Assertions.assertThrows(IOException.class,
                () -> storage.listObjects("oss://my-bucket/stage/", null),
                "Truncated page with no resolvable marker must throw, not loop forever");
    }

    @Test
    void listObjects_notTruncated_hasNoContinuationToken() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        OSSObjectSummary s1 = new OSSObjectSummary();
        s1.setKey("stage/a.parquet");
        ObjectListing listing = new ObjectListing();
        listing.setObjectSummaries(List.of(s1));
        listing.setTruncated(false);
        Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class))).thenReturn(listing);

        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);
        RemoteObjects result = storage.listObjects("oss://my-bucket/stage/", null);

        Assertions.assertFalse(result.isTruncated());
        Assertions.assertNull(result.getContinuationToken());
    }

    @Test
    void putObject_translatesServerSideOssExceptionToIoException() {
        // OSSException (server-side, e.g. AccessDenied) is a sibling of ClientException, not a
        // subclass; it must be caught and translated, not allowed to escape as an unchecked
        // exception that bypasses the throws-IOException contract.
        OSS mockOss = Mockito.mock(OSS.class);
        Mockito.when(mockOss.putObject(Mockito.any(PutObjectRequest.class)))
                .thenThrow(new com.aliyun.oss.OSSException("Access denied"));
        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        byte[] content = "x".getBytes(StandardCharsets.UTF_8);
        Assertions.assertThrows(IOException.class, () -> storage.putObject("oss://my-bucket/k.txt",
                RequestBody.of(new ByteArrayInputStream(content), content.length)));
    }

    @Test
    void headObject_usesOssNativeClientAndMapsMetadata() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        ObjectMetadata metadata = new ObjectMetadata();
        metadata.setContentLength(34L);
        metadata.setHeader("ETag", "etag-head");
        metadata.setLastModified(new Date(22334455L));
        Mockito.when(mockOss.getObjectMetadata("my-bucket", "stage/f2.parquet"))
                .thenReturn(metadata);

        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        RemoteObject result = storage.headObject("oss://my-bucket/stage/f2.parquet");

        Assertions.assertEquals("stage/f2.parquet", result.getKey());
        Assertions.assertEquals("stage/f2.parquet", result.getRelativePath());
        Assertions.assertEquals("etag-head", result.getEtag());
        Assertions.assertEquals(34L, result.getSize());
        Assertions.assertEquals(22334455L, result.getModificationTime());
    }

    @Test
    void putObject_usesOssNativeClientWithRequestBody() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        byte[] content = "hello oss".getBytes(StandardCharsets.UTF_8);
        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        storage.putObject("oss://my-bucket/stage/f3.txt",
                RequestBody.of(new ByteArrayInputStream(content), content.length));

        ArgumentCaptor<PutObjectRequest> captor = ArgumentCaptor.forClass(PutObjectRequest.class);
        Mockito.verify(mockOss).putObject(captor.capture());
        Assertions.assertEquals("my-bucket", captor.getValue().getBucketName());
        Assertions.assertEquals("stage/f3.txt", captor.getValue().getKey());
        Assertions.assertEquals(content.length, captor.getValue().getMetadata().getContentLength());
    }

    @Test
    void copyObject_usesOssNativeClient() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        storage.copyObject("oss://my-bucket/src.txt", "oss://my-bucket/dst.txt");

        ArgumentCaptor<CopyObjectRequest> captor = ArgumentCaptor.forClass(CopyObjectRequest.class);
        Mockito.verify(mockOss).copyObject(captor.capture());
        Assertions.assertEquals("my-bucket", captor.getValue().getSourceBucketName());
        Assertions.assertEquals("src.txt", captor.getValue().getSourceKey());
        Assertions.assertEquals("my-bucket", captor.getValue().getDestinationBucketName());
        Assertions.assertEquals("dst.txt", captor.getValue().getDestinationKey());
    }

    @Test
    void deleteObjectsByKeys_usesOssNativeBatchDelete() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        Mockito.when(mockOss.deleteObjects(Mockito.any(DeleteObjectsRequest.class)))
                .thenReturn(new DeleteObjectsResult(Collections.emptyList()));
        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);

        storage.deleteObjectsByKeys("my-bucket", List.of("a.txt", "b.txt"));

        ArgumentCaptor<DeleteObjectsRequest> captor = ArgumentCaptor.forClass(DeleteObjectsRequest.class);
        Mockito.verify(mockOss).deleteObjects(captor.capture());
        Assertions.assertEquals("my-bucket", captor.getValue().getBucketName());
        Assertions.assertTrue(captor.getValue().isQuiet());
        Assertions.assertEquals(List.of("a.txt", "b.txt"), captor.getValue().getKeys());
    }

    @Test
    void listObjectsWithOptions_returnsCommonPrefixesAndResolvesPrefixOnlyMarker() throws Exception {
        OSS mockOss = Mockito.mock(OSS.class);
        ObjectListing listing = new ObjectListing();
        listing.setCommonPrefixes(List.of("repo/__ss_a/", "repo/__ss_b/"));
        listing.setTruncated(true);
        listing.setNextMarker(null);
        Mockito.when(mockOss.listObjects(Mockito.any(ListObjectsRequest.class))).thenReturn(listing);

        OssObjStorage storage = new TestableOssObjStorage(buildBasicProps(), mockOss);
        RemoteObjects result = storage.listObjectsWithOptions(
                "oss://my-bucket/repo/__ss_",
                ObjectListOptions.builder().delimiter("/").build());

        ArgumentCaptor<ListObjectsRequest> captor = ArgumentCaptor.forClass(ListObjectsRequest.class);
        Mockito.verify(mockOss).listObjects(captor.capture());
        Assertions.assertEquals("repo/__ss_", captor.getValue().getPrefix());
        Assertions.assertEquals("/", captor.getValue().getDelimiter());
        Assertions.assertEquals(List.of("repo/__ss_a/", "repo/__ss_b/"), result.getCommonPrefixes());
        Assertions.assertTrue(result.getObjectList().isEmpty());
        Assertions.assertTrue(result.isTruncated());
        Assertions.assertEquals("repo/__ss_b/", result.getContinuationToken());
    }

    // ------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------

    private Map<String, String> buildBasicProps() {
        Map<String, String> props = new HashMap<>();
        props.put("OSS_ENDPOINT", "https://oss-cn-hangzhou.aliyuncs.com");
        props.put("OSS_ACCESS_KEY", "testAK");
        props.put("OSS_SECRET_KEY", "testSK");
        props.put("OSS_BUCKET", "my-bucket");
        props.put("OSS_REGION", "cn-hangzhou");
        return props;
    }

    /** Subclass that injects a mock OSS client, bypassing real credential requirements. */
    private static class TestableOssObjStorage extends OssObjStorage {
        private final OSS mockOss;

        TestableOssObjStorage(Map<String, String> props, OSS mockOss) {
            super(props);
            this.mockOss = mockOss;
        }

        @Override
        protected OSS buildOssClient(boolean pathStyle) {
            return mockOss;
        }
    }

    private static class InspectableOssObjStorage extends OssObjStorage {
        InspectableOssObjStorage(Map<String, String> props, CredentialsProvider environmentProvider) {
            super(OssFileSystemProperties.of(props), environmentProvider);
        }

        OSS createClient() throws IOException {
            return buildOssClient(false);
        }
    }
}
