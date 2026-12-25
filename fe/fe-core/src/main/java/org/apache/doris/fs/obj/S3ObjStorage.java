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

package org.apache.doris.fs.obj;

import org.apache.doris.backup.Status;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.ObjectStorageGlob;
import org.apache.doris.common.util.S3URI;
import org.apache.doris.common.util.S3Util;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.property.common.AwsCredentialsProviderFactory;
import org.apache.doris.datasource.property.common.AwsCredentialsProviderMode;
import org.apache.doris.datasource.property.storage.AbstractS3CompatibleProperties;
import org.apache.doris.datasource.property.storage.S3Properties;
import org.apache.doris.fs.FileSystemIOException;
import org.apache.doris.fs.GlobListResult;
import org.apache.doris.fs.RemoteIterator;
import org.apache.doris.fs.remote.RemoteFile;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.apache.hadoop.fs.Path;
import org.apache.http.HttpStatus;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.Nullable;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CommonPrefix;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request.Builder;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class S3ObjStorage implements ObjStorage<S3Client> {
    private static final Logger LOG = LogManager.getLogger(S3ObjStorage.class);
    private S3Client client;

    protected AbstractS3CompatibleProperties s3Properties;

    private boolean isUsePathStyle = false;

    private boolean forceParsingByStandardUri = false;

    public S3ObjStorage(AbstractS3CompatibleProperties properties) {
        this.s3Properties = properties;
        isUsePathStyle = Boolean.parseBoolean(properties.getUsePathStyle());
        forceParsingByStandardUri = Boolean.parseBoolean(s3Properties.getForceParsingByStandardUrl());
    }

    @Override
    public S3Client getClient() {
        if (client == null) {
            client = s3Properties.createS3Client(s3Properties.getEndpoint(), isUsePathStyle);
        }
        return client;
    }

    /**
     * Lists files from a given S3 path, optionally recursively, and populates the provided result list
     * with metadata about each file.
     *
     * @param remotePath the full S3 path, e.g., "s3://my-bucket/path/to/dir/"
     * @param recursive  whether to list files recursively
     * @param result     the list to populate with file metadata
     * @return Status.OK if successful, or an appropriate error status
     */
    public Status listFiles(String remotePath, boolean recursive, List<RemoteFile> result) {
        return listFiles(remotePath, recursive, result, () -> { });
    }

    public Status listFiles(String remotePath, boolean recursive, List<RemoteFile> result, Runnable checkCancelled) {
        try {
            checkCancelled.run();
            S3URI s3Uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
            String bucket = s3Uri.getBucket();
            // prefix should end with '/' for directories
            String key = s3Uri.getKey();
            String schemaAndBucket = remotePath.substring(0, remotePath.length() - key.length());

            String prefix = key.endsWith("/") ? key : key + "/";
            // obtain configured S3 client
            S3Client s3 = getClient();
            String continuationToken = null;
            do {
                ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder()
                        .bucket(bucket)
                        .prefix(prefix);

                if (!recursive) {
                    requestBuilder.delimiter("/"); // group "directories" at current level
                }

                if (continuationToken != null) {
                    requestBuilder.continuationToken(continuationToken);
                }

                checkCancelled.run();
                ListObjectsV2Response response = s3.listObjectsV2(requestBuilder.build());
                checkCancelled.run();
                // Files
                for (S3Object s3Object : response.contents()) {
                    if (s3Object.key().equals(prefix)) {
                        continue;
                    }
                    RemoteFile remoteFile = new RemoteFile(
                            toPath(schemaAndBucket, s3Object.key()),
                            false,
                            s3Object.size(),
                            0L,
                            s3Object.lastModified().toEpochMilli(),
                            null
                    );
                    result.add(remoteFile);
                }

                // Simulated directories
                if (!recursive) {
                    for (CommonPrefix dir : response.commonPrefixes()) {
                        RemoteFile remoteFile = new RemoteFile(
                                toPath(bucket, dir.prefix()),
                                true,
                                0L,
                                0L,
                                0L,
                                null
                        );
                        result.add(remoteFile);
                    }
                }

                continuationToken = response.nextContinuationToken();

            } while (continuationToken != null);

        } catch (CancellationException e) {
            throw e;
        } catch (NoSuchKeyException e) {
            return Status.OK;
        } catch (Exception e) {
            return new Status(Status.ErrCode.COMMON_ERROR, e.getMessage());
        }

        return Status.OK;
    }

    public RemoteIterator<RemoteFile> listFilesIterator(String remotePath, boolean recursive,
            BooleanSupplier cancelled) throws FileSystemIOException {
        final S3URI uri;
        try {
            uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
        } catch (Exception e) {
            throw new FileSystemIOException(e.getMessage(), e);
        }
        String key = uri.getKey();
        String base = remotePath.substring(0, remotePath.length() - key.length());
        String prefix = key.endsWith("/") ? key : key + "/";
        return new RemoteIterator<RemoteFile>() {
            private Iterator<S3Object> objects = Collections.emptyIterator();
            private Iterator<CommonPrefix> directories = Collections.emptyIterator();
            private String token;
            private boolean finished;
            private boolean observedFile;
            private RemoteFile next;

            @Override
            public boolean hasNext() throws FileSystemIOException {
                if (cancelled.getAsBoolean()) {
                    throw new CancellationException("File listing cancelled");
                }
                if (next != null) {
                    return true;
                }
                try {
                    while (true) {
                        while (objects.hasNext()) {
                            S3Object file = objects.next();
                            if (file.key().equals(prefix)) {
                                continue;
                            }
                            next = new RemoteFile(toPath(base, file.key()), false, file.size(), 0L,
                                    file.lastModified().toEpochMilli(), null);
                            return true;
                        }
                        if (directories.hasNext()) {
                            next = new RemoteFile(toPath(uri.getBucket(), directories.next().prefix()),
                                    true, 0L, 0L, 0L, null);
                            return true;
                        }
                        if (finished) {
                            return false;
                        }
                        if (cancelled.getAsBoolean()) {
                            throw new CancellationException("File listing cancelled");
                        }
                        ListObjectsV2Request.Builder request = ListObjectsV2Request.builder()
                                .bucket(uri.getBucket()).prefix(prefix).continuationToken(token);
                        if (!recursive) {
                            request.delimiter("/");
                        }
                        ListObjectsV2Response response = getClient().listObjectsV2(request.build());
                        objects = response.contents().iterator();
                        directories = recursive ? Collections.emptyIterator() : response.commonPrefixes().iterator();
                        token = response.nextContinuationToken();
                        finished = token == null;
                    }
                } catch (NoSuchKeyException e) {
                    if (observedFile) {
                        throw new FileSystemIOException(Status.ErrCode.COMMON_ERROR, e.getMessage(), e);
                    }
                    close();
                    return false;
                } catch (CancellationException e) {
                    throw e;
                } catch (Exception e) {
                    throw new FileSystemIOException(Status.ErrCode.COMMON_ERROR, e.getMessage(), e);
                }
            }

            @Override
            public RemoteFile next() throws FileSystemIOException {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                observedFile = true;
                RemoteFile file = next;
                next = null;
                return file;
            }

            @Override
            public void close() {
                objects = Collections.emptyIterator();
                directories = Collections.emptyIterator();
                next = null;
                finished = true;
            }
        };
    }

    protected static Path toPath(String schemaAndBucket, String key) {
        // Ensure inputs are not null
        if (schemaAndBucket == null) {
            schemaAndBucket = "";
        }
        if (key == null) {
            key = "";
        }

        // Remove trailing slashes from the base (e.g., "s3://bucket/")
        String cleanedBase = schemaAndBucket.replaceAll("/+$", "");

        // Remove leading slashes from the key (e.g., "/path/to/file")
        String cleanedKey = key.replaceAll("^/+", "");

        // Combine cleaned base and key to form a valid Hadoop Path
        return new Path(cleanedBase + "/" + cleanedKey);
    }

    public Status listDirectories(String remotePath, Set<String> result) {
        try {
            S3URI s3Uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
            String bucket = s3Uri.getBucket();
            String key = s3Uri.getKey();
            String schemeAndBucket = remotePath.substring(0, remotePath.length() - key.length());

            String prefix = key.endsWith("/") ? key : key + "/";
            ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder()
                    .bucket(bucket)
                    .prefix(prefix)
                    .delimiter("/");

            String continuationToken = null;
            do {
                if (continuationToken != null) {
                    requestBuilder.continuationToken(continuationToken);
                }

                ListObjectsV2Response response = getClient().listObjectsV2(requestBuilder.build());

                for (CommonPrefix dir : response.commonPrefixes()) {
                    result.add(schemeAndBucket + dir.prefix());
                }
                continuationToken = response.nextContinuationToken();
            } while (continuationToken != null);

        } catch (Exception e) {
            return new Status(Status.ErrCode.COMMON_ERROR, e.getMessage());
        }
        return Status.OK;
    }


    @Override
    public Triple<String, String, String> getStsToken() throws DdlException {
        Map<String, String> backendProperties = s3Properties.getBackendConfigProperties();
        String roleArn = backendProperties.get(S3Properties.Env.ROLE_ARN);
        if (StringUtils.isBlank(roleArn)) {
            throw new DdlException("Missing [AWS_ROLE_ARN] in properties.");
        }
        String externalId = backendProperties.get(S3Properties.Env.EXTERNAL_ID);
        String region = StringUtils.defaultIfBlank(s3Properties.getRegion(), "us-east-1");
        try (StsClient stsClient = buildStsClient(buildStsSourceCredentialsProvider(backendProperties), region)) {
            AssumeRoleRequest.Builder requestBuilder = AssumeRoleRequest.builder()
                    .roleArn(roleArn)
                    .durationSeconds(Config.sts_duration)
                    .roleSessionName("doris_" + UUID.randomUUID().toString().replace("-", ""));
            if (StringUtils.isNotBlank(externalId)) {
                requestBuilder.externalId(externalId);
            }
            AssumeRoleResponse assumeRoleResponse = stsClient.assumeRole(requestBuilder.build());
            Credentials credentials = assumeRoleResponse.credentials();
            return Triple.of(credentials.accessKeyId(), credentials.secretAccessKey(), credentials.sessionToken());
        } catch (Exception e) {
            LOG.warn("Failed to get s3 sts token, roleArn={}", roleArn, e);
            throw new DdlException("Failed to get s3 sts token: " + Util.getRootCauseMessage(e));
        }
    }

    protected StsClient buildStsClient(AwsCredentialsProvider credentialsProvider, String region) {
        return StsClient.builder()
                .credentialsProvider(credentialsProvider)
                .region(Region.of(region))
                .build();
    }

    private AwsCredentialsProvider buildStsSourceCredentialsProvider(Map<String, String> backendProperties) {
        String accessKey = backendProperties.get(S3Properties.Env.ACCESS_KEY);
        String secretKey = backendProperties.get(S3Properties.Env.SECRET_KEY);
        String sessionToken = backendProperties.get(S3Properties.Env.TOKEN);
        if (StringUtils.isNotBlank(accessKey) && StringUtils.isNotBlank(secretKey)) {
            if (StringUtils.isNotBlank(sessionToken)) {
                return StaticCredentialsProvider.create(
                        AwsSessionCredentials.create(accessKey, secretKey, sessionToken));
            }
            return StaticCredentialsProvider.create(AwsBasicCredentials.create(accessKey, secretKey));
        }

        if (Config.aws_credentials_provider_version.equalsIgnoreCase("v2")) {
            String providerType = backendProperties.get("AWS_CREDENTIALS_PROVIDER_TYPE");
            AwsCredentialsProviderMode providerMode = AwsCredentialsProviderMode.fromString(providerType);
            return AwsCredentialsProviderFactory.createV2(providerMode, false);
        }
        return DefaultCredentialsProvider.create();
    }

    @Override
    public Status headObject(String remotePath) {
        try {
            S3URI uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
            HeadObjectResponse response = getClient()
                    .headObject(HeadObjectRequest.builder().bucket(uri.getBucket()).key(uri.getKey()).build());
            if (LOG.isDebugEnabled()) {
                LOG.debug("headObject success: {}, response: {}", remotePath, response);
            }
            return Status.OK;
        } catch (S3Exception e) {
            if (e.statusCode() == HttpStatus.SC_NOT_FOUND) {
                return new Status(Status.ErrCode.NOT_FOUND, "remote path does not exist: " + remotePath);
            } else {
                LOG.warn("headObject failed:", e);
                return new Status(Status.ErrCode.COMMON_ERROR, "headObject failed: " + Util.getRootCauseMessage(e));
            }
        } catch (UserException ue) {
            LOG.warn("connect to s3 failed: ", ue);
            return new Status(Status.ErrCode.COMMON_ERROR, "connect to s3 failed: " + Util.getRootCauseMessage(ue));
        }
    }

    @Override
    public Status getObject(String remoteFilePath, File localFile) {
        try {
            S3URI uri = S3URI.create(remoteFilePath, isUsePathStyle, forceParsingByStandardUri);
            GetObjectResponse response = getClient().getObject(
                    GetObjectRequest.builder().bucket(uri.getBucket()).key(uri.getKey()).build(), localFile.toPath());
            if (LOG.isDebugEnabled()) {
                LOG.debug("get file {} success: {}", remoteFilePath, response);
            }
            return Status.OK;
        } catch (S3Exception s3Exception) {
            LOG.warn("connect to s3 failed with s3 exception", s3Exception);
            return new Status(
                    Status.ErrCode.COMMON_ERROR,
                    "get file from s3 error: " + s3Exception.awsErrorDetails().errorMessage()
                            + ". Root cause: " + Util.getRootCauseMessage(s3Exception));
        } catch (UserException ue) {
            LOG.warn("connect to s3 failed: ", ue);
            return new Status(Status.ErrCode.COMMON_ERROR, "connect to s3 failed: " + Util.getRootCauseMessage(ue));
        } catch (Exception e) {
            LOG.warn("connect to s3 failed with unexpected exception", e);
            return new Status(Status.ErrCode.COMMON_ERROR, Util.getRootCauseMessage(e));
        }
    }

    @Override
    public Status putObject(String remotePath, @Nullable InputStream content, long contentLength) {
        try {
            S3URI uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
            RequestBody body = RequestBody.fromInputStream(content, contentLength);
            PutObjectResponse response =
                    getClient()
                            .putObject(
                                    PutObjectRequest.builder().bucket(uri.getBucket()).key(uri.getKey()).build(),
                                    body);
            if (LOG.isDebugEnabled()) {
                LOG.debug("put object success: {}", response);
            }
            return Status.OK;
        } catch (S3Exception e) {
            LOG.warn("put object failed: ", e);
            return new Status(Status.ErrCode.COMMON_ERROR, "put object failed: " + Util.getRootCauseMessage(e));
        } catch (Exception ue) {
            LOG.warn("connect to s3 failed: ", ue);
            return new Status(Status.ErrCode.COMMON_ERROR, "connect to s3 failed: " + Util.getRootCauseMessage(ue));
        }
    }

    @Override
    public Status deleteObject(String remotePath) {
        try {
            S3URI uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
            DeleteObjectResponse response =
                    getClient()
                            .deleteObject(
                                    DeleteObjectRequest.builder().bucket(uri.getBucket()).key(uri.getKey()).build());
            if (LOG.isDebugEnabled()) {
                LOG.debug("delete file {} success: {}", remotePath, response);
            }
            return Status.OK;
        } catch (S3Exception e) {
            LOG.warn("delete file failed: ", e);
            if (e.statusCode() == HttpStatus.SC_NOT_FOUND) {
                return Status.OK;
            }
            return new Status(Status.ErrCode.COMMON_ERROR, "delete file failed: " + Util.getRootCauseMessage(e));
        } catch (UserException ue) {
            LOG.warn("connect to s3 failed: ", ue);
            return new Status(Status.ErrCode.COMMON_ERROR, "connect to s3 failed: " + Util.getRootCauseMessage(ue));
        }
    }

    @Override
    public Status deleteObjects(String absolutePath) {
        try {
            S3URI baseUri = S3URI.create(absolutePath, isUsePathStyle, forceParsingByStandardUri);
            String continuationToken = "";
            boolean isTruncated = false;
            long totalObjects = 0;
            do {
                RemoteObjects objects = listObjects(absolutePath, continuationToken);
                List<RemoteObject> objectList = objects.getObjectList();
                if (!objectList.isEmpty()) {
                    Delete delete = Delete.builder()
                            .objects(objectList.stream()
                                    .map(RemoteObject::getKey)
                                    .map(k -> ObjectIdentifier.builder().key(k).build())
                                    .collect(Collectors.toList()))
                            .build();
                    DeleteObjectsRequest req = DeleteObjectsRequest.builder()
                            .bucket(baseUri.getBucket())
                            .delete(delete)
                            .build();

                    DeleteObjectsResponse resp = getClient().deleteObjects(req);
                    if (!resp.errors().isEmpty()) {
                        // S3 can return HTTP 200 with per-object errors. Callers must not treat the prefix as empty.
                        String message = "Failed to delete " + resp.errors().size() + " of " + objectList.size()
                                + " objects in the S3 batch";
                        LOG.warn(message);
                        return new Status(Status.ErrCode.COMMON_ERROR, message);
                    }
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("{} of {} objects deleted for dir {}",
                                resp.deleted().size(), objectList.size(), absolutePath);
                        totalObjects += objectList.size();
                    }
                }

                isTruncated = objects.isTruncated();
                continuationToken = objects.getContinuationToken();
            } while (isTruncated);
            if (LOG.isDebugEnabled()) {
                LOG.debug("total delete {} objects for dir {}", totalObjects, absolutePath);
            }
            return Status.OK;
        } catch (DdlException e) {
            LOG.warn("deleteObjects:", e);
            return new Status(Status.ErrCode.COMMON_ERROR,
                    "list objects for delete objects failed: " + Util.getRootCauseMessage(e));
        } catch (Exception e) {
            LOG.warn(String.format("delete objects %s failed", absolutePath), e);
            return new Status(Status.ErrCode.COMMON_ERROR, "delete objects failed: " + Util.getRootCauseMessage(e));
        }
    }

    @Override
    public Status copyObject(String origFilePath, String destFilePath) {
        try {
            S3URI origUri = S3URI.create(origFilePath, isUsePathStyle, forceParsingByStandardUri);
            S3URI descUri = S3URI.create(destFilePath, isUsePathStyle, forceParsingByStandardUri);
            CopyObjectResponse response = getClient()
                    .copyObject(
                            CopyObjectRequest.builder()
                                    .copySource(origUri.getBucket() + "/" + origUri.getKey())
                                    .destinationBucket(descUri.getBucket())
                                    .destinationKey(descUri.getKey())
                                    .build());
            if (LOG.isDebugEnabled()) {
                LOG.debug("copy file from {} to {} success: {} ", origFilePath, destFilePath, response);
            }
            return Status.OK;
        } catch (S3Exception e) {
            LOG.warn("copy file failed: ", e);
            return new Status(Status.ErrCode.COMMON_ERROR, "copy file failed: " + Util.getRootCauseMessage(e));
        } catch (UserException ue) {
            LOG.warn("copy to s3 failed: ", ue);
            return new Status(Status.ErrCode.COMMON_ERROR, "connect to s3 failed: " + Util.getRootCauseMessage(ue));
        }
    }

    @Override
    public RemoteObjects listObjects(String absolutePath, String continuationToken) throws DdlException {
        String bucket = "";
        String prefix = "";
        try {
            S3URI uri = S3URI.create(absolutePath, isUsePathStyle, forceParsingByStandardUri);
            bucket = uri.getBucket();
            prefix = uri.getKey();
            ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder()
                    .bucket(bucket)
                    .prefix(normalizePrefix(prefix));
            if (!StringUtils.isEmpty(continuationToken)) {
                requestBuilder.continuationToken(continuationToken);
            }
            ListObjectsV2Response response = getClient().listObjectsV2(requestBuilder.build());
            List<RemoteObject> remoteObjects = new ArrayList<>();
            for (S3Object c : response.contents()) {
                String relativePath = getRelativePath(prefix, c.key());
                remoteObjects.add(new RemoteObject(c.key(), relativePath, c.eTag(), c.size()));
            }
            return new RemoteObjects(remoteObjects, response.isTruncated(), response.nextContinuationToken());
        } catch (NoSuchKeyException e0) {
            LOG.info("NoSuchKey error when listing objects, treat as empty response. bucket={}, prefix={}",
                    bucket, prefix);
            return new RemoteObjects(new ArrayList<>(), false, "");
        } catch (Exception e) {
            LOG.warn(String.format("Failed to list objects for S3: %s", absolutePath), e);
            throw new DdlException("Failed to list objects for S3, Error message: " + Util.getRootCauseMessage(e), e);
        }
    }

    public Status multipartUpload(String remotePath, @Nullable InputStream inputStream, long totalBytes) {
        Status st = Status.OK;
        long uploadedBytes = 0;
        int bytesRead = 0;
        byte[] buffer = new byte[CHUNK_SIZE];
        int partNumber = 1;

        String uploadId = null;
        S3URI uri = null;
        Map<Integer, String> etags = new HashMap<>();

        try {
            uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
            CreateMultipartUploadRequest createMultipartUploadRequest = CreateMultipartUploadRequest.builder()
                    .bucket(uri.getBucket())
                    .key(uri.getKey())
                    .build();
            CreateMultipartUploadResponse createMultipartUploadResponse = getClient()
                    .createMultipartUpload(createMultipartUploadRequest);

            uploadId = createMultipartUploadResponse.uploadId();

            while (uploadedBytes < totalBytes && (bytesRead = inputStream.read(buffer)) != -1) {
                uploadedBytes += bytesRead;
                UploadPartRequest uploadPartRequest = UploadPartRequest.builder()
                        .bucket(uri.getBucket())
                        .key(uri.getKey())
                        .uploadId(uploadId)
                        .partNumber(partNumber).build();
                RequestBody body = RequestBody
                        .fromInputStream(new ByteArrayInputStream(buffer, 0, bytesRead), bytesRead);
                UploadPartResponse uploadPartResponse = getClient().uploadPart(uploadPartRequest, body);

                etags.put(partNumber, uploadPartResponse.eTag());
                partNumber++;
                uploadedBytes += bytesRead;
            }

            List<CompletedPart> completedParts = etags.entrySet().stream()
                    .map(entry -> CompletedPart.builder()
                            .partNumber(entry.getKey())
                            .eTag(entry.getValue())
                            .build())
                    .collect(Collectors.toList());
            CompletedMultipartUpload completedMultipartUpload = CompletedMultipartUpload.builder()
                    .parts(completedParts)
                    .build();

            CompleteMultipartUploadRequest completeMultipartUploadRequest = CompleteMultipartUploadRequest.builder()
                    .bucket(uri.getBucket())
                    .key(uri.getKey())
                    .uploadId(uploadId)
                    .multipartUpload(completedMultipartUpload)
                    .build();

            getClient().completeMultipartUpload(completeMultipartUploadRequest);
        } catch (Exception e) {
            LOG.warn("remotePath:{}, ", remotePath, e);
            st = new Status(Status.ErrCode.COMMON_ERROR, "Failed to multipartUpload " + remotePath
                    + " reason: " + Util.getRootCauseMessage(e));

            if (uri != null && uploadId != null) {
                try {
                    AbortMultipartUploadRequest abortMultipartUploadRequest = AbortMultipartUploadRequest.builder()
                            .bucket(uri.getBucket())
                            .key(uri.getKey())
                            .uploadId(uploadId)
                            .build();
                    getClient().abortMultipartUpload(abortMultipartUploadRequest);
                } catch (Exception e1) {
                    LOG.warn("Failed to abort multipartUpload {}", remotePath, e1);
                }
            }
        }
        return st;
    }

    ListObjectsV2Response listObjectsV2(ListObjectsV2Request request) throws UserException {
        return getClient().listObjectsV2(request);
    }

    /**
     * List all files under the given path with glob pattern.
     * For example, if the path is "s3://bucket/path/to/*.csv",
     * it will list all files under "s3://bucket/path/to/" with ".csv" suffix.
     * <p>
     * Copy from `AzureObjStorage.GlobList`
     */
    public Status globList(String remotePath, List<RemoteFile> result, boolean fileNameOnly) {
        GlobListResult globListResult = globListInternal(remotePath, result, fileNameOnly, null, -1, -1);
        return globListResult.getStatus();
    }

    /**
     * List all files under the given path with glob pattern.
     * For example, if the path is "s3://bucket/path/to/*.csv",
     * it will list all files under "s3://bucket/path/to/" with ".csv" suffix.
     * <p>
     * Limit: Starting from startFile, until the total file size is greater than fileSizeLimit,
     * or the number of files is greater than fileNumLimit.
     *
     * @return GlobListResult
     */
    public GlobListResult globListWithLimit(String remotePath, List<RemoteFile> result, String startFile,
            long fileSizeLimit, long fileNumLimit) {
        return globListInternal(remotePath, result, false, startFile, fileSizeLimit, fileNumLimit);
    }

    /**
     * List all files under the given path with glob pattern.
     * For example, if the path is "s3://bucket/path/to/*.csv",
     * it will list all files under "s3://bucket/path/to/" with ".csv" suffix.
     * <p>
     * Copy from `AzureObjStorage.GlobList`
     */
    private GlobListResult globListInternal(String remotePath, List<RemoteFile> result, boolean fileNameOnly,
            String startFile, long fileSizeLimit, long fileNumLimit) {
        long roundCnt = 0;
        long elementCnt = 0;
        long matchCnt = 0;
        long matchFileSize = 0L;
        long startTime = System.nanoTime();
        String currentMaxFile = "";
        boolean hasLimits = fileSizeLimit > 0 || fileNumLimit > 0;
        String bucket = "";
        String finalPrefix = "";
        try {
            S3URI uri = S3URI.create(remotePath, isUsePathStyle, forceParsingByStandardUri);
            // Directory bucket check for limit scenario
            if ((hasLimits || (startFile != null && !startFile.isEmpty())) && uri.useS3DirectoryBucket()) {
                throw new RuntimeException("S3 directory buckets do not support key-based pagination");
            }

            bucket = uri.getBucket();

            // Optimization: For deterministic paths (no wildcards like *, ?),
            // use HEAD requests instead of listing to avoid requiring ListBucket permission.
            // This is useful when only GetObject permission is granted.
            // Controlled by config: s3_skip_list_for_deterministic_path
            // Note: Skip when using path style because path-style parsing of virtual-host URLs
            // can produce accidental HEAD successes where LIST would correctly fail.
            // (e.g., http://bucket.endpoint/key with path_style=true: HEAD URL coincidentally
            // matches the correct virtual-host URL, while LIST URL format is different and fails)
            String keyPattern = uri.getKey();
            if (Config.s3_skip_list_for_deterministic_path
                    && !isUsePathStyle
                    && S3Util.isDeterministicPattern(keyPattern)
                    && !hasLimits && startFile == null) {
                GlobListResult headResult = globListByHeadRequests(
                        bucket, keyPattern, result, fileNameOnly, startTime);
                if (headResult != null) {
                    return headResult;
                }
                // If headResult is null, fall through to use listing
            }

            String globPath = ObjectStorageGlob.expandNumericRanges(keyPattern);

            if (LOG.isDebugEnabled()) {
                LOG.debug("globList globPath:{}, remotePath:{}", globPath, remotePath);
            }
            Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex(globPath));
            HashSet<String> directorySet = new HashSet<>();

            String listPrefix = S3Util.getLongestPrefix(globPath); // similar to Azure
            if (LOG.isDebugEnabled()) {
                LOG.debug("globList listPrefix: '{}' (from globPath: '{}')", listPrefix, globPath);
            }

            // For Directory Buckets, ensure proper prefix handling using standardized approach.
            // Other S3-compatible stores can safely expand bounded glob fragments into narrower
            // list prefixes, while still applying the complete glob matcher to returned keys.
            finalPrefix = listPrefix;
            List<String> listPrefixes;
            if (!hasLimits && uri.useS3DirectoryBucket()) {
                String adjustedPrefix = S3URI.getDirectoryPrefixForGlob(listPrefix);
                if (LOG.isDebugEnabled() && !adjustedPrefix.equals(listPrefix)) {
                    LOG.debug("Directory bucket detected, adjusting prefix from '{}' to '{}'",
                            listPrefix, adjustedPrefix);
                }
                finalPrefix = adjustedPrefix;
                listPrefixes = Collections.singletonList(adjustedPrefix);
            } else {
                listPrefixes = S3Util.getGlobListPrefixes(globPath);
            }

            boolean reachLimit = false;
            String lastMatchedKey = "";
            listPrefixesLoop:
            for (String currentListPrefix : listPrefixes) {
                Builder builder = ListObjectsV2Request.builder()
                        .bucket(bucket)
                        .prefix(currentListPrefix);
                if (startFile != null && !startFile.isEmpty()) {
                    builder.startAfter(startFile);
                }
                ListObjectsV2Request request = builder.build();

                boolean isTruncated;
                do {
                    roundCnt++;
                    ListObjectsV2Response response = listObjectsV2(request);
                    for (S3Object obj : response.contents()) {
                        elementCnt++;

                        // After reaching the page limit, find the next matching key across the
                        // remaining page(s) and expanded prefixes so pagination remains correct.
                        if (reachLimit) {
                            java.nio.file.Path checkPath = Paths.get(obj.key());
                            if (matcher.matcher(checkPath.toString()).matches()) {
                                currentMaxFile = obj.key();
                                break listPrefixesLoop;
                            }
                            continue;
                        }

                        java.nio.file.Path objPath = Paths.get(obj.key());

                        boolean isPrefix = false;
                        while (objPath != null && objPath.normalize().toString().startsWith(listPrefix)) {
                            if (!matcher.matcher(objPath.toString()).matches()) {
                                isPrefix = true;
                                objPath = objPath.getParent();
                                continue;
                            }
                            if (directorySet.contains(objPath.normalize().toString())) {
                                break;
                            }
                            if (isPrefix) {
                                directorySet.add(objPath.normalize().toString());
                            }

                            matchCnt++;
                            matchFileSize += obj.size();
                            RemoteFile remoteFile = new RemoteFile(
                                    fileNameOnly ? objPath.getFileName().toString() :
                                            "s3://" + bucket + "/" + objPath.toString(),
                                    !isPrefix,
                                    isPrefix ? -1 : obj.size(),
                                    isPrefix ? -1 : obj.size(),
                                    isPrefix ? 0 : obj.lastModified().toEpochMilli()
                            );
                            result.add(remoteFile);
                            lastMatchedKey = obj.key();

                            if (hasLimits && reachLimit(result.size(), matchFileSize,
                                    fileSizeLimit, fileNumLimit)) {
                                reachLimit = true;
                                break;
                            }

                            objPath = objPath.getParent();
                            isPrefix = true;
                        }
                    }

                    isTruncated = response.isTruncated();
                    if (isTruncated) {
                        request = request.toBuilder()
                                .continuationToken(response.nextContinuationToken())
                                .build();
                    }
                } while (isTruncated && (!reachLimit || currentMaxFile.isEmpty()));
            }

            if (currentMaxFile.isEmpty()) {
                currentMaxFile = lastMatchedKey;
            }

            if (LOG.isDebugEnabled()) {
                LOG.debug("remotePath:{}, result:{}", remotePath, result);
            }
            return new GlobListResult(Status.OK, currentMaxFile, bucket, finalPrefix);
        } catch (NoSuchKeyException e0) {
            LOG.info("NoSuchKey error when listing objects, treat as empty response. bucket={}, prefix={}",
                    bucket, finalPrefix);
            return new GlobListResult(Status.OK, "", bucket, finalPrefix);
        } catch (Exception e) {
            LOG.warn("Errors while getting file status", e);
            return new GlobListResult(new Status(Status.ErrCode.COMMON_ERROR,
                    "Errors while getting file status " + Util.getRootCauseMessage(e)));
        } finally {
            long endTime = System.nanoTime();
            long duration = endTime - startTime;
            if (LOG.isDebugEnabled()) {
                LOG.debug("process {} elements under prefix {} for {} round, match {} elements, take {} ms",
                        elementCnt, remotePath, roundCnt, matchCnt,
                        duration / 1000 / 1000);
            }
        }
    }

    /**
     * Get file metadata using HEAD requests for deterministic paths.
     * This avoids requiring ListBucket permission when only GetObject permission is granted.
     *
     * @param bucket       S3 bucket name
     * @param keyPattern   The key pattern (may contain {..} brace or [...] bracket patterns but no wildcards)
     * @param result       List to store matching RemoteFile objects
     * @param fileNameOnly If true, only store file names; otherwise store full S3 paths
     * @param startTime    Start time for logging duration
     * @return GlobListResult if successful, null if should fall back to listing
     */
    private GlobListResult globListByHeadRequests(String bucket, String keyPattern,
            List<RemoteFile> result, boolean fileNameOnly, long startTime) {
        try {
            List<String> expandedPaths = ObjectStorageGlob.exactKeys(keyPattern);
            if (expandedPaths == null) {
                return null;
            }

            // Fall back to listing if too many paths to avoid overwhelming S3 with HEAD requests
            // Controlled by config: s3_head_request_max_paths
            if (expandedPaths.size() > Config.s3_head_request_max_paths) {
                LOG.info("Expanded path count {} exceeds limit {}, falling back to LIST",
                        expandedPaths.size(), Config.s3_head_request_max_paths);
                return null;
            }

            if (LOG.isDebugEnabled()) {
                LOG.debug("Using HEAD requests for deterministic path pattern, expanded to {} paths",
                        expandedPaths.size());
            }

            long matchCnt = 0;
            for (String key : expandedPaths) {
                String fullPath = "s3://" + bucket + "/" + key;
                try {
                    HeadObjectResponse headResponse = getClient()
                            .headObject(HeadObjectRequest.builder()
                                    .bucket(bucket)
                                    .key(key)
                                    .build());

                    matchCnt++;
                    RemoteFile remoteFile = new RemoteFile(
                            fileNameOnly ? Paths.get(key).getFileName().toString() : fullPath,
                            true, // isFile
                            headResponse.contentLength(),
                            headResponse.contentLength(),
                            headResponse.lastModified() != null
                                    ? headResponse.lastModified().toEpochMilli() : 0
                    );
                    result.add(remoteFile);

                    if (LOG.isDebugEnabled()) {
                        LOG.debug("HEAD success for {}: size={}", fullPath, headResponse.contentLength());
                    }
                } catch (NoSuchKeyException e) {
                    // File does not exist, skip it (this is expected for some expanded patterns)
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("File does not exist (skipped): {}", fullPath);
                    }
                } catch (S3Exception e) {
                    if (e.statusCode() == HttpStatus.SC_NOT_FOUND) {
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("File does not exist (skipped): {}", fullPath);
                        }
                    } else {
                        throw e;
                    }
                }
            }

            if (LOG.isDebugEnabled()) {
                long duration = System.nanoTime() - startTime;
                LOG.debug("Deterministic path HEAD requests: checked {} paths, found {} files, took {} ms",
                        expandedPaths.size(), matchCnt, duration / 1000 / 1000);
            }

            return new GlobListResult(Status.OK, "", bucket, "");
        } catch (Exception e) {
            LOG.warn("Failed to use HEAD requests, falling back to listing: {}", e.getMessage());
            return null;
        }
    }

    private static boolean reachLimit(int matchFileCnt, long matchFileSize, long sizeLimit, long fileNum) {
        if (matchFileCnt < 0 || sizeLimit < 0 || fileNum < 0) {
            return false;
        }
        if (fileNum > 0 && matchFileCnt >= fileNum) {
            LOG.info(
                    "reach file num limit fileNum:{} objectFiles count:{}",
                    fileNum,
                    matchFileCnt);
            return true;
        }

        if (sizeLimit > 0 && matchFileSize >= sizeLimit) {
            LOG.info(
                    "reach size limit sizeLimit:{}, objectFilesSize:{}",
                    sizeLimit,
                    matchFileSize);
            return true;
        }
        return false;
    }

    @Override
    public synchronized void close() throws Exception {
        if (client != null) {
            try {
                client.close();
            } catch (Exception e) {
                LOG.warn("Failed to close S3 client: {}", e.getMessage(), e);
            }
            client = null;
        }
    }
}
