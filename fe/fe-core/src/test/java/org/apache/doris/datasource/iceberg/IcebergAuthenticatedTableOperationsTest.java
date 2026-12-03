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

package org.apache.doris.datasource.iceberg;

import org.apache.doris.common.security.authentication.ExecutionAuthenticator;
import org.apache.doris.common.security.authentication.HadoopExecutionAuthenticator;

import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.LocationProvider;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

public class IcebergAuthenticatedTableOperationsTest {
    @Test
    public void testTemporaryOperationsAndSchemaFenceSurviveCommitRetry() throws Exception {
        InMemoryCatalog catalog = new InMemoryCatalog();
        catalog.initialize("catalog", Collections.emptyMap());
        catalog.createNamespace(Namespace.of("db"));
        Table original = catalog.createTable(TableIdentifier.of("db", "events"),
                new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned());
        FileIO raw = original.io();
        UserGroupInformation user = UserGroupInformation.createRemoteUser("authenticated_writer");
        ExecutionAuthenticator authenticator = new HadoopExecutionAuthenticator(() -> user);
        HadoopFileIO hadoop = new HadoopFileIO(new Configuration(false)) {
            private void checkIdentity() {
                try {
                    Assert.assertEquals("authenticated_writer",
                            UserGroupInformation.getCurrentUser().getShortUserName());
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public InputFile newInputFile(String path) {
                checkIdentity();
                return raw.newInputFile(path);
            }

            @Override
            public InputFile newInputFile(String path, long length) {
                checkIdentity();
                return raw.newInputFile(path, length);
            }

            @Override
            public OutputFile newOutputFile(String path) {
                checkIdentity();
                return raw.newOutputFile(path);
            }

            @Override
            public void deleteFile(String path) {
                checkIdentity();
                raw.deleteFile(path);
            }
        };
        RetryingOperations operations = new RetryingOperations(((BaseTable) original).operations(), hadoop);
        Table writeTable = new BaseTable(operations, original.name());
        IcebergMetadataOps ops = Mockito.mock(IcebergMetadataOps.class);
        IcebergExternalMetaCache.WritableTableLease lease =
                Mockito.mock(IcebergExternalMetaCache.WritableTableLease.class);
        Mockito.when(lease.getAuthenticator()).thenReturn(authenticator);
        IcebergWriteSchemaContext schema = Mockito.mock(IcebergWriteSchemaContext.class);
        IcebergTransaction write = new IcebergTransaction(ops);
        FieldUtils.writeField(write, "table", writeTable, true);
        FieldUtils.writeField(write, "writableTableLease", lease, true);
        FieldUtils.writeField(write, "writeSchemaContext", Optional.of(schema), true);
        try {
            authenticator.execute(() -> {
                Transaction transaction = write.newWriteTransaction();
                FileIO authenticated = transaction.table().io();
                Assert.assertTrue(authenticated instanceof IcebergAuthenticatedFileIO);
                for (int i = 0; i < 2; i++) {
                    transaction.newAppend().appendFile(DataFiles.builder(transaction.table().spec())
                            .withPath("memory://warehouse/data-" + i + ".parquet").withFileSizeInBytes(1)
                            .withRecordCount(1).build()).commit();
                    Assert.assertSame("Every intermediate temp ops must keep authenticated IO",
                            authenticated, transaction.table().io());
                }
                transaction.commitTransaction();
            });
            original.refresh();
            Assert.assertEquals("2", original.currentSnapshot().summary().get("total-records"));
            Assert.assertEquals(2, operations.attempts.get());
            Mockito.verify(schema, Mockito.times(2))
                    .validateCurrentSchema(Mockito.any(Table.class), Mockito.eq(false));
        } finally {
            IcebergAuthenticatedFileIO.dropCache(hadoop);
            raw.close();
        }
    }

    private static class RetryingOperations implements TableOperations {
        private final TableOperations delegate;
        private final FileIO fileIO;
        private final AtomicInteger attempts = new AtomicInteger();

        private RetryingOperations(TableOperations delegate, FileIO fileIO) {
            this.delegate = delegate;
            this.fileIO = fileIO;
        }

        @Override
        public TableMetadata current() {
            return delegate.current();
        }

        @Override
        public TableMetadata refresh() {
            return delegate.refresh();
        }

        @Override
        public void commit(TableMetadata base, TableMetadata metadata) {
            if (attempts.incrementAndGet() == 1) {
                throw new CommitFailedException("Retry the final metadata CAS");
            }
            delegate.commit(base, metadata);
        }

        @Override
        public FileIO io() {
            return fileIO;
        }

        @Override
        public EncryptionManager encryption() {
            return delegate.encryption();
        }

        @Override
        public String metadataFileLocation(String fileName) {
            return delegate.metadataFileLocation(fileName);
        }

        @Override
        public LocationProvider locationProvider() {
            return delegate.locationProvider();
        }

        @Override
        public TableOperations temp(TableMetadata metadata) {
            // Deliberately return the delegate's distinct temp ops with its unauthenticated raw IO.
            return delegate.temp(metadata);
        }
    }
}
