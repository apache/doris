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

package org.apache.iceberg;

import org.apache.iceberg.encryption.EncryptionManager;

import java.nio.ByteBuffer;
import java.util.List;

/** Package bridge for changing only the storage location of a borrowed SDK descriptor. */
public final class DorisRelocatedFiles {
    private DorisRelocatedFiles() {
    }

    public static DataFile at(DataFile file, String location) {
        return location.equals(file.location()) ? file : new RelocatedDataFile(file, location);
    }

    public static DeleteFile at(DeleteFile file, String location) {
        return location.equals(file.location()) ? file : new RelocatedDeleteFile(file, location);
    }

    public static ManifestFile at(ManifestFile file, String location) {
        return location.equals(file.path()) ? file : new RelocatedManifestFile(file, location);
    }

    /** Relocate the manifest list while retaining its root-key resolution chain. */
    public static ManifestListFile at(ManifestListFile file, String location) {
        if (location.equals(file.location())) {
            return file;
        }
        return new ManifestListFile() {
            @Override
            public String location() {
                return location;
            }

            @Override
            public String encryptionKeyID() {
                return file.encryptionKeyID();
            }

            @Override
            public ByteBuffer decryptKeyMetadata(EncryptionManager manager) {
                return file.decryptKeyMetadata(manager);
            }
        };
    }

    /** Reconstruct the SDK descriptor without dropping the snapshot's manifest-list key ID. */
    public static ManifestListFile manifestList(Snapshot snapshot) {
        return new BaseManifestListFile(snapshot.manifestListLocation(), snapshot.keyId());
    }

    private static final class RelocatedDataFile extends Delegates.DelegatingDataFile {
        private final DataFile file;
        private final String location;

        private RelocatedDataFile(DataFile file, String location) {
            super(file);
            this.file = file;
            this.location = location;
        }

        @Override
        public CharSequence path() {
            return location;
        }

        @Override
        public String location() {
            return location;
        }

        @Override
        public DeletionVector deletionVector() {
            return file.deletionVector();
        }

        @Override
        DataFile wrap(DataFile copy) {
            return new RelocatedDataFile(copy, location);
        }
    }

    private static final class RelocatedDeleteFile extends Delegates.DelegatingDeleteFile {
        private final String location;

        private RelocatedDeleteFile(DeleteFile file, String location) {
            super(file);
            this.location = location;
        }

        @Override
        public CharSequence path() {
            return location;
        }

        @Override
        public String location() {
            return location;
        }

        @Override
        DeleteFile wrap(DeleteFile copy) {
            return new RelocatedDeleteFile(copy, location);
        }
    }

    private static final class RelocatedManifestFile implements ManifestFile {
        private final ManifestFile file;
        private final String location;

        private RelocatedManifestFile(ManifestFile file, String location) {
            this.file = file;
            this.location = location;
        }

        @Override
        public String path() {
            return location;
        }

        @Override
        public long length() {
            return file.length();
        }

        @Override
        public int partitionSpecId() {
            return file.partitionSpecId();
        }

        @Override
        public ManifestContent content() {
            return file.content();
        }

        @Override
        public long sequenceNumber() {
            return file.sequenceNumber();
        }

        @Override
        public long minSequenceNumber() {
            return file.minSequenceNumber();
        }

        @Override
        public Long snapshotId() {
            return file.snapshotId();
        }

        @Override
        public Integer addedFilesCount() {
            return file.addedFilesCount();
        }

        @Override
        public Long addedRowsCount() {
            return file.addedRowsCount();
        }

        @Override
        public Integer existingFilesCount() {
            return file.existingFilesCount();
        }

        @Override
        public Long existingRowsCount() {
            return file.existingRowsCount();
        }

        @Override
        public Integer deletedFilesCount() {
            return file.deletedFilesCount();
        }

        @Override
        public Long deletedRowsCount() {
            return file.deletedRowsCount();
        }

        @Override
        public List<PartitionFieldSummary> partitions() {
            return file.partitions();
        }

        @Override
        public ByteBuffer keyMetadata() {
            return file.keyMetadata();
        }

        @Override
        public Long firstRowId() {
            return file.firstRowId();
        }

        @Override
        public ManifestBitmap manifestDeletionVector() {
            return file.manifestDeletionVector();
        }

        @Override
        public int formatVersion() {
            return file.formatVersion();
        }

        @Override
        public ManifestFile copy() {
            return new RelocatedManifestFile(file.copy(), location);
        }
    }
}
