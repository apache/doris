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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.iceberg.encryption.NativeFileCryptoParameters;
import org.apache.iceberg.encryption.NativelyEncryptedFile;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.BulkDeletionFailureException;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;
import org.apache.iceberg.io.SupportsBulkOperations;
import org.junit.After;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.security.PrivilegedExceptionAction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class IcebergAuthenticatedFileIOTest {
    // Direct adapter tests need the owner that production table operations and leases normally provide.
    private final List<HadoopFileIO> delegates = new ArrayList<>();

    @After
    public void closeDelegates() {
        delegates.forEach(HadoopFileIO::close);
        delegates.clear();
    }

    private IcebergAuthenticatedFileIO authenticatedFileIO(
            HadoopFileIO delegate, ExecutionAuthenticator authenticator) {
        delegates.add(delegate);
        return new IcebergAuthenticatedFileIO(delegate, authenticator);
    }

    @Test
    public void testNativeEncryptionParametersRemainAvailable() {
        InputFile input = Mockito.mock(InputFile.class,
                Mockito.withSettings().extraInterfaces(NativelyEncryptedFile.class));
        OutputFile output = Mockito.mock(OutputFile.class,
                Mockito.withSettings().extraInterfaces(NativelyEncryptedFile.class));
        NativeFileCryptoParameters parameters = Mockito.mock(NativeFileCryptoParameters.class);
        Mockito.when(((NativelyEncryptedFile) input).nativeCryptoParameters()).thenReturn(parameters);
        Mockito.when(((NativelyEncryptedFile) output).nativeCryptoParameters()).thenReturn(parameters);
        HadoopFileIO delegate = new HadoopFileIO(new Configuration(false)) {
            @Override
            public InputFile newInputFile(String path) {
                return input;
            }

            @Override
            public OutputFile newOutputFile(String path) {
                return output;
            }
        };
        IcebergAuthenticatedFileIO io = authenticatedFileIO(delegate, authenticator("catalog_writer"));
        NativelyEncryptedFile wrappedInput = (NativelyEncryptedFile) io.newInputFile("memory://warehouse/data");
        NativelyEncryptedFile wrappedOutput = (NativelyEncryptedFile) io.newOutputFile("memory://warehouse/data");
        Assert.assertSame(parameters, wrappedInput.nativeCryptoParameters());
        Assert.assertSame(parameters, wrappedOutput.nativeCryptoParameters());
        wrappedInput.setNativeCryptoParameters(parameters);
        wrappedOutput.setNativeCryptoParameters(parameters);
        Mockito.verify((NativelyEncryptedFile) input).setNativeCryptoParameters(parameters);
        Mockito.verify((NativelyEncryptedFile) output).setNativeCryptoParameters(parameters);
    }

    @Test
    public void testDeferredFileOperationsUseCatalogIdentity() throws Exception {
        UserGroupInformation caller = UserGroupInformation.getCurrentUser();
        CheckingFileIO delegate = new CheckingFileIO("catalog_writer");
        IcebergAuthenticatedFileIO io = authenticatedFileIO(delegate, authenticator("catalog_writer"));
        OutputFile output = io.newOutputFile("memory://warehouse/data");
        // HDFS encryption zones can contact KMS when the stream is created, after the FileIO factory returns.
        try (PositionOutputStream stream = output.create()) {
            stream.write(new byte[] {1, 2, 3});
        }
        InputFile input = io.newInputFile(output.location(), 3);
        Assert.assertTrue(input.exists());
        Assert.assertEquals(3, input.getLength());
        try (SeekableInputStream stream = input.newStream()) {
            Assert.assertEquals(1, stream.read());
        }
        Assert.assertEquals(3, output.toInputFile().getLength());
        try (PositionOutputStream stream = output.createOrOverwrite()) {
            stream.write(4);
        }
        io.deleteFile(output.location());
        Assert.assertThrows(NotFoundException.class, () -> delegate.files.newInputFile(output.location()));
        Assert.assertEquals(caller, UserGroupInformation.getCurrentUser());
    }

    @Test
    public void testBulkDeletePreservesRetriesAndPartialFailureCount() throws IOException {
        CheckingFileIO delegate = new CheckingFileIO("catalog_writer");
        FileIO io = authenticatedFileIO(delegate, authenticator("catalog_writer"));
        Assert.assertTrue("Transaction cleanup must retain HadoopFileIO bulk retry semantics",
                io instanceof SupportsBulkOperations);
        for (String path : Arrays.asList("transient", "success", "permanent", "other-success")) {
            delegate.files.newOutputFile(path).create().close();
        }
        SupportsBulkOperations bulk = (SupportsBulkOperations) io;
        bulk.deleteFiles(Arrays.asList("transient", "success"));
        Assert.assertEquals(2, delegate.deleteAttempts.get("transient").get());
        Assert.assertEquals(1, delegate.deleteAttempts.get("success").get());
        BulkDeletionFailureException error = Assert.assertThrows(BulkDeletionFailureException.class,
                () -> bulk.deleteFiles(Arrays.asList("permanent", "other-success")));
        Assert.assertEquals(1, error.numberFailedObjects());
        Assert.assertEquals("HadoopFileIO retries three times after the first attempt",
                4, delegate.deleteAttempts.get("permanent").get());
        Assert.assertEquals(1, delegate.deleteAttempts.get("other-success").get());
    }

    @Test
    public void testAuthenticationFailureDoesNotAccessDelegateAndCanRecover() {
        CheckingFileIO delegate = new CheckingFileIO("catalog_writer");
        ExecutionAuthenticator healthy = authenticator("catalog_writer");
        AtomicBoolean unavailable = new AtomicBoolean(true);
        IOException failure = new IOException("Authentication temporarily unavailable");
        ExecutionAuthenticator auth = new ExecutionAuthenticator() {
            @Override
            public <T> T execute(Callable<T> task) throws Exception {
                if (unavailable.get()) {
                    throw failure;
                }
                return healthy.execute(task);
            }
        };
        IcebergAuthenticatedFileIO io = authenticatedFileIO(delegate, auth);
        UncheckedIOException error = Assert.assertThrows(UncheckedIOException.class,
                () -> io.newOutputFile("memory://warehouse/data"));
        Assert.assertSame(failure, error.getCause());
        Assert.assertEquals(0, delegate.outputFactories.get());
        unavailable.set(false);
        Assert.assertNotNull(io.newOutputFile("memory://warehouse/data"));
        Assert.assertEquals(1, delegate.outputFactories.get());
    }

    @Test
    public void testBorrowedCloseDoesNotCloseCatalogFileIO() {
        CheckingFileIO delegate = new CheckingFileIO("catalog_writer");
        IcebergAuthenticatedFileIO io = authenticatedFileIO(delegate, authenticator("catalog_writer"));
        io.close();
        Assert.assertFalse(delegate.closed.get());
        Assert.assertNotNull(io.newOutputFile("memory://warehouse/still-open"));
        delegate.close();
        Assert.assertTrue(delegate.closed.get());
    }

    @Test
    public void testDelegateRuntimeFailureIsPreserved() {
        RuntimeException failure = new RuntimeIOException(new IOException("Storage unavailable"));
        CheckingFileIO delegate = new CheckingFileIO("catalog_writer") {
            @Override
            public OutputFile newOutputFile(String path) {
                throw failure;
            }
        };
        IcebergAuthenticatedFileIO io = authenticatedFileIO(delegate, authenticator("catalog_writer"));
        Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class,
                () -> io.newOutputFile("memory://warehouse/data")));
    }

    @Test
    public void testInterruptedAuthenticationPreservesInterrupt() {
        boolean interruptedBeforeTest = Thread.interrupted();
        try {
            InterruptedException failure = new InterruptedException("Authentication interrupted");
            ExecutionAuthenticator auth = new ExecutionAuthenticator() {
                @Override
                public <T> T execute(Callable<T> task) throws Exception {
                    throw failure;
                }
            };
            IcebergAuthenticatedFileIO io = authenticatedFileIO(
                    new CheckingFileIO("catalog_writer"), auth);
            Assert.assertSame(failure, Assert.assertThrows(RuntimeException.class,
                    () -> io.newOutputFile("memory://warehouse/data")).getCause());
            Assert.assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
            if (interruptedBeforeTest) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static ExecutionAuthenticator authenticator(String user) {
        UserGroupInformation ugi = UserGroupInformation.createRemoteUser(user);
        return new ExecutionAuthenticator() {
            @Override
            public <T> T execute(Callable<T> task) throws Exception {
                return ugi.doAs((PrivilegedExceptionAction<T>) task::call);
            }
        };
    }

    private static class CheckingFileIO extends HadoopFileIO {
        private final String user;
        private final InMemoryFileIO files = new InMemoryFileIO();
        private final Map<String, AtomicInteger> deleteAttempts = new ConcurrentHashMap<>();
        private final AtomicInteger outputFactories = new AtomicInteger();
        private final AtomicBoolean closed = new AtomicBoolean();

        private CheckingFileIO(String user) {
            super(new Configuration(false));
            this.user = user;
        }

        private void checkIdentity() {
            try {
                Assert.assertEquals("File access must use its catalog identity", user,
                        UserGroupInformation.getCurrentUser().getShortUserName());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public OutputFile newOutputFile(String path) {
            checkIdentity();
            outputFactories.incrementAndGet();
            OutputFile output = files.newOutputFile(path);
            return new OutputFile() {
                @Override
                public PositionOutputStream create() {
                    checkIdentity();
                    return output.create();
                }

                @Override
                public PositionOutputStream createOrOverwrite() {
                    checkIdentity();
                    return output.createOrOverwrite();
                }

                @Override
                public String location() {
                    return output.location();
                }

                @Override
                public InputFile toInputFile() {
                    checkIdentity();
                    return newInputFile(path);
                }
            };
        }

        @Override
        public InputFile newInputFile(String path) {
            checkIdentity();
            InputFile input = files.newInputFile(path);
            return new InputFile() {
                @Override
                public long getLength() {
                    checkIdentity();
                    return input.getLength();
                }

                @Override
                public SeekableInputStream newStream() {
                    checkIdentity();
                    return input.newStream();
                }

                @Override
                public String location() {
                    return input.location();
                }

                @Override
                public boolean exists() {
                    checkIdentity();
                    return input.exists();
                }
            };
        }

        @Override
        public InputFile newInputFile(String path, long length) {
            return newInputFile(path);
        }

        @Override
        public void deleteFile(String path) {
            checkIdentity();
            int attempt = deleteAttempts.computeIfAbsent(path, key -> new AtomicInteger()).incrementAndGet();
            if (path.equals("permanent") || path.equals("transient") && attempt == 1) {
                throw new RuntimeIOException(new IOException("Temporary storage failure"));
            }
            files.deleteFile(path);
        }

        @Override
        public void close() {
            closed.set(true);
            files.close();
        }
    }
}
