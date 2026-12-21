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

package org.apache.iceberg.gcp.gcs;

import org.apache.iceberg.gcp.GCPProperties;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;

import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageBatch;
import com.google.cloud.storage.StorageBatchResult;
import com.google.cloud.storage.StorageException;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Carries the SDK billing project through metadata maintenance requests. */
public final class RequesterPaysGcsFileIO extends GCSFileIO {
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(RequesterPaysGcsFileIO.class);

    private final String userProject;
    private final int deleteBatchSize;

    public RequesterPaysGcsFileIO(Map<String, String> properties) {
        GCPProperties options = new GCPProperties(properties);
        this.userProject = options.userProject().orElseThrow(IllegalArgumentException::new);
        this.deleteBatchSize = options.deleteBatchSize();
        super.initialize(properties);
    }

    @Override
    public InputFile newInputFile(String path) {
        return newInputFile(path, 0L);
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return new BilledInputFile((GCSInputFile) super.newInputFile(path, length), length > 0 ? length : null);
    }

    @Override
    public OutputFile newOutputFile(String path) {
        return new BilledOutputFile((GCSOutputFile) super.newOutputFile(path));
    }

    private Blob billedMetadata(BaseGCSFile file) {
        // Iceberg consults object metadata separately for lengths and existence checks.
        return file.storage().get(file.blobId(), Storage.BlobGetOption.userProject(userProject));
    }

    private final class BilledInputFile extends GCSInputFile {
        private Blob metadata;

        private BilledInputFile(BaseGCSFile file, Long length) {
            super(file.storage(), file.gcsFileSystem(), file.blobId(), length, file.gcpProperties(), file.metrics());
        }

        @Override
        protected Blob getBlob() {
            if (metadata == null) {
                metadata = billedMetadata(this);
            }
            return metadata;
        }
    }

    private final class BilledOutputFile extends GCSOutputFile {
        private Blob metadata;

        private BilledOutputFile(GCSOutputFile file) {
            super(file.storage(), file.gcsFileSystem(), file.blobId(), file.gcpProperties(), file.metrics());
        }

        @Override
        protected Blob getBlob() {
            if (metadata == null) {
                metadata = billedMetadata(this);
            }
            return metadata;
        }

        @Override
        public InputFile toInputFile() {
            return new BilledInputFile(this, null);
        }
    }

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
        GCSLocation location = new GCSLocation(prefix);
        // Iceberg applies userProject to streams only. Dry-run maintenance needs it on listing too.
        return () -> client(prefix).list(location.bucket(), Storage.BlobListOption.prefix(location.prefix()),
                        Storage.BlobListOption.userProject(userProject))
                .streamAll().map(RequesterPaysGcsFileIO::fileInfo).iterator();
    }

    private static FileInfo fileInfo(Blob blob) {
        OffsetDateTime created = blob.getCreateTimeOffsetDateTime();
        return new FileInfo("gs://" + blob.getBucket() + "/" + blob.getName(), blob.getSize(),
                created == null ? 0 : created.toInstant().toEpochMilli());
    }

    @Override
    public void deleteFile(String path) {
        if (!client(path).delete(BlobId.fromGsUtilUri(path), Storage.BlobSourceOption.userProject(userProject))) {
            LOG.warn("Failed to delete path: {}", path);
        }
    }

    @Override
    public void deletePrefix(String prefix) {
        deleteFiles(Iterables.transform(listPrefix(prefix), FileInfo::location));
    }

    @Override
    public void deleteFiles(Iterable<String> paths) {
        int failures = 0;
        for (List<String> pathsInBatch : Iterables.partition(paths, deleteBatchSize)) {
            StorageBatch batch = client(pathsInBatch.get(0)).batch();
            List<StorageBatchResult<Boolean>> results = new ArrayList<>(pathsInBatch.size());
            for (String path : pathsInBatch) {
                results.add(batch.delete(BlobId.fromGsUtilUri(path),
                        Storage.BlobSourceOption.userProject(userProject)));
            }
            batch.submit();
            for (StorageBatchResult<Boolean> result : results) {
                try {
                    result.get();
                } catch (StorageException failed) {
                    failures++;
                }
            }
        }
        if (failures > 0) {
            throw new BulkDeletionFailureException(failures);
        }
    }
}
