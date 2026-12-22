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

package org.apache.doris.connector.iceberg;

import org.apache.doris.filesystem.s3.S3FileSystemProperties;

import com.google.common.collect.Iterables;
import org.apache.iceberg.CatalogUtil;
import org.apache.iceberg.aws.AwsClientProperties;
import org.apache.iceberg.aws.HttpClientProperties;
import org.apache.iceberg.aws.s3.S3FileIO;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.io.DelegateFileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.io.SupportsStorageCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** A table-owned S3 client with per-request credentials. Paths outside its scope keep the SDK's routing. */
final class VendedS3FileIO implements DelegateFileIO {
    private final DelegateFileIO original;
    private final String prefix;
    private final S3FileIO s3;
    private final Supplier<Map<String, String>> credentials;

    VendedS3FileIO(DelegateFileIO original, String prefix, Map<String, String> options,
            Supplier<Map<String, String>> credentials) {
        this.original = original;
        this.prefix = prefix;
        this.credentials = credentials;
        this.s3 = new S3FileIO(() -> client(options));
        s3.initialize(options);
    }

    private S3Client client(Map<String, String> options) {
        AwsClientProperties aws = new AwsClientProperties(options);
        HttpClientProperties http = new HttpClientProperties(options);
        S3FileIOProperties storage = new S3FileIOProperties(options);
        // Keep the SDK's default client settings. Replacing FileIO credentials in place closes clients
        // underneath concurrent manifest reads, so resolve the tuple when each request is signed instead.
        return S3Client.builder()
                .applyMutation(aws::applyClientRegionConfiguration)
                .applyMutation(aws::applyLegacyMd5Plugin)
                .applyMutation(http::applyHttpClientConfigurations)
                .applyMutation(storage::applyEndpointConfigurations)
                .applyMutation(storage::applyServiceConfigurations)
                .credentialsProvider(this::resolveCredentials)
                .applyMutation(storage::applySignerConfiguration)
                .applyMutation(storage::applyUserAgentConfigurations)
                .applyMutation(storage::applyRetryConfigurations)
                .build();
    }

    private AwsSessionCredentials resolveCredentials() {
        Map<String, String> session = credentials.get();
        return AwsSessionCredentials.create(session.get(S3FileIOProperties.ACCESS_KEY_ID),
                session.get(S3FileIOProperties.SECRET_ACCESS_KEY), session.get(S3FileIOProperties.SESSION_TOKEN));
    }

    Map<String, String> currentProperties() {
        Map<String, String> session = credentials.get();
        Map<String, String> current = rotate(s3.properties(), session);
        // The BE converter prefers Doris aliases over SDK names. Publish the entire session together
        // so an inherited alias cannot pair an old access key with a renewed token.
        current.put(S3FileSystemProperties.ACCESS_KEY, session.get(S3FileIOProperties.ACCESS_KEY_ID));
        current.put(S3FileSystemProperties.SECRET_KEY, session.get(S3FileIOProperties.SECRET_ACCESS_KEY));
        current.put(S3FileSystemProperties.SESSION_TOKEN, session.get(S3FileIOProperties.SESSION_TOKEN));
        return current;
    }

    private static Map<String, String> rotate(Map<String, String> options, Map<String, String> session) {
        Map<String, String> current = new HashMap<>(options);
        current.remove(S3FileIOProperties.SESSION_TOKEN_EXPIRES_AT_MS);
        current.putAll(session);
        return current;
    }

    private static Map<String, String> snapshot(Map<String, String> options, Map<String, String> session) {
        Map<String, String> frozen = rotate(options, session);
        // Detached SDK clients would otherwise fetch credentials again and reject sessions without expiry.
        frozen.put(AwsClientProperties.REFRESH_CREDENTIALS_ENABLED, "false");
        return frozen;
    }

    private Object writeReplace() {
        // Serialized scan tasks must carry only SDK classes and a snapshot, never the live REST session.
        Object conf = original instanceof ResolvingFileIO ? ((ResolvingFileIO) original).getConf() : null;
        Map<String, String> session = credentials.get();
        List<StorageCredential> scopes = ((SupportsStorageCredentials) original).credentials();
        Map<String, String> root = original.properties();
        if (scopes.isEmpty() || s3.properties().get(S3FileIOProperties.SESSION_TOKEN)
                .equals(root.get(S3FileIOProperties.SESSION_TOKEN))) {
            root = snapshot(root, session);
        }
        if (!scopes.isEmpty()) {
            scopes = List.of(StorageCredential.create(prefix, snapshot(scopes.get(0).config(), session)));
        }
        return CatalogUtil.loadFileIO(original.getClass().getName(), root, conf, scopes);
    }

    private DelegateFileIO io(String path) {
        return IcebergVendedCredentials.covers(prefix, path) ? s3 : original;
    }

    @Override
    public Map<String, String> properties() {
        return original.properties();
    }

    @Override
    public InputFile newInputFile(String path) {
        return io(path).newInputFile(path);
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return io(path).newInputFile(path, length);
    }

    @Override
    public OutputFile newOutputFile(String path) {
        return io(path).newOutputFile(path);
    }

    @Override
    public void deleteFile(String path) {
        io(path).deleteFile(path);
    }

    @Override
    public void deleteFiles(Iterable<String> paths) {
        for (List<String> batch : Iterables.partition(paths, 1000)) {
            batch.stream().collect(Collectors.groupingBy(this::io)).forEach(DelegateFileIO::deleteFiles);
        }
    }

    @Override
    public Iterable<FileInfo> listPrefix(String path) {
        return io(path).listPrefix(path);
    }

    @Override
    public void deletePrefix(String path) {
        io(path).deletePrefix(path);
    }

    @Override
    public void close() {
        try {
            s3.close();
        } finally {
            original.close();
        }
    }
}
