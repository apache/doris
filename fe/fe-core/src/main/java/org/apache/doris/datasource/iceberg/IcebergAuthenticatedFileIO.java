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

import com.google.common.collect.MapMaker;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.encryption.NativeFileCryptoParameters;
import org.apache.iceberg.encryption.NativelyEncryptedFile;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.FileInfo;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.io.PositionOutputStream;
import org.apache.iceberg.io.SeekableInputStream;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentMap;

/** Authenticates write-side Hadoop access while preserving the SDK's bulk-delete policy. */
final class IcebergAuthenticatedFileIO extends HadoopFileIO {
    private static final ConcurrentMap<HadoopFileIO, Map<ExecutionAuthenticator, IcebergAuthenticatedFileIO>>
            BINDINGS = new MapMaker().weakKeys().makeMap();

    private final WeakReference<HadoopFileIO> delegate;
    private final ExecutionAuthenticator authenticator;

    IcebergAuthenticatedFileIO(HadoopFileIO delegate, ExecutionAuthenticator authenticator) {
        super(delegate.getConf());
        this.delegate = new WeakReference<>(delegate);
        this.authenticator = Objects.requireNonNull(authenticator, "authenticator");
    }

    static IcebergAuthenticatedFileIO withAuthentication(HadoopFileIO delegate,
            ExecutionAuthenticator authenticator) {
        Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(authenticator, "authenticator");
        Map<ExecutionAuthenticator, IcebergAuthenticatedFileIO> bindings =
                BINDINGS.computeIfAbsent(delegate, ignored -> new IdentityHashMap<>());
        synchronized (bindings) {
            // ManifestFiles keys its content cache by FileIO identity. Reuse one binding per exact identity.
            return bindings.computeIfAbsent(authenticator,
                    auth -> new IcebergAuthenticatedFileIO(delegate, auth));
        }
    }

    static void dropCache(FileIO rawIO) {
        Map<ExecutionAuthenticator, IcebergAuthenticatedFileIO> bindings = BINDINGS.get(rawIO);
        if (bindings == null) {
            return;
        }
        List<IcebergAuthenticatedFileIO> snapshot;
        synchronized (bindings) {
            snapshot = new ArrayList<>(bindings.values());
        }
        // Retained writers can repopulate caches after invalidation, so preserve the binding for later drops.
        snapshot.forEach(ManifestFiles::dropCache);
    }

    private HadoopFileIO delegate() {
        // The writer's operations/lease retain the raw IO. A strong value-to-key edge would leak weak bindings.
        return Objects.requireNonNull(delegate.get(), "Catalog FileIO is no longer retained");
    }

    @Override
    public InputFile newInputFile(String path) {
        return input(execute(() -> delegate().newInputFile(path)));
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        return input(execute(() -> delegate().newInputFile(path, length)));
    }

    @Override
    public OutputFile newOutputFile(String path) {
        OutputFile output = execute(() -> delegate().newOutputFile(path));
        return output instanceof NativelyEncryptedFile
                ? new NativeOutput(output) : new AuthenticatedOutput(output);
    }

    @Override
    public void deleteFile(String path) {
        execute(() -> {
            delegate().deleteFile(path);
            return null;
        });
    }

    // Inherited HadoopFileIO.deleteFiles keeps its shared executor, configured parallelism and retries;
    // its virtual per-file calls reach deleteFile above and authenticate on each actual worker.

    @Override
    public Iterable<FileInfo> listPrefix(String prefix) {
        return () -> {
            Iterator<FileInfo> iterator = execute(() -> delegate().listPrefix(prefix).iterator());
            return new Iterator<FileInfo>() {
                @Override
                public boolean hasNext() {
                    return execute(iterator::hasNext);
                }

                @Override
                public FileInfo next() {
                    return execute(iterator::next);
                }

                @Override
                public void remove() {
                    execute(() -> {
                        iterator.remove();
                        return null;
                    });
                }
            };
        };
    }

    @Override
    public void deletePrefix(String prefix) {
        execute(() -> {
            delegate().deletePrefix(prefix);
            return null;
        });
    }

    @Override
    public Map<String, String> properties() {
        return delegate().properties();
    }

    @Override
    public void close() {
        // The retained catalog generation owns the delegate; a transaction must not close shared FileIO.
    }

    private InputFile input(InputFile input) {
        return input instanceof NativelyEncryptedFile
                ? new NativeInput(input) : new AuthenticatedInput(input);
    }

    private <T> T execute(Callable<T> task) {
        try {
            return authenticator.execute(task);
        } catch (RuntimeException e) {
            throw e;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted during authenticated Iceberg file access", e);
        } catch (Exception e) {
            throw new RuntimeException("Failed to execute authenticated Iceberg file access", e);
        }
    }

    private class AuthenticatedInput implements InputFile {
        private final InputFile input;

        private AuthenticatedInput(InputFile input) {
            this.input = input;
        }

        @Override
        public long getLength() {
            return execute(input::getLength);
        }

        @Override
        public SeekableInputStream newStream() {
            return execute(input::newStream);
        }

        @Override
        public String location() {
            return input.location();
        }

        @Override
        public boolean exists() {
            return execute(input::exists);
        }
    }

    private final class NativeInput extends AuthenticatedInput implements NativelyEncryptedFile {
        private final NativelyEncryptedFile encrypted;

        private NativeInput(InputFile input) {
            super(input);
            encrypted = (NativelyEncryptedFile) input;
        }

        @Override
        public NativeFileCryptoParameters nativeCryptoParameters() {
            return encrypted.nativeCryptoParameters();
        }

        @Override
        public void setNativeCryptoParameters(NativeFileCryptoParameters parameters) {
            encrypted.setNativeCryptoParameters(parameters);
        }
    }

    private class AuthenticatedOutput implements OutputFile {
        private final OutputFile output;

        private AuthenticatedOutput(OutputFile output) {
            this.output = output;
        }

        @Override
        public PositionOutputStream create() {
            // Deferred stream creation can contact KMS using the ambient UGI after the factory returned.
            return execute(output::create);
        }

        @Override
        public PositionOutputStream createOrOverwrite() {
            return execute(output::createOrOverwrite);
        }

        @Override
        public String location() {
            return output.location();
        }

        @Override
        public InputFile toInputFile() {
            return input(execute(output::toInputFile));
        }
    }

    private final class NativeOutput extends AuthenticatedOutput implements NativelyEncryptedFile {
        private final NativelyEncryptedFile encrypted;

        private NativeOutput(OutputFile output) {
            super(output);
            encrypted = (NativelyEncryptedFile) output;
        }

        @Override
        public NativeFileCryptoParameters nativeCryptoParameters() {
            return encrypted.nativeCryptoParameters();
        }

        @Override
        public void setNativeCryptoParameters(NativeFileCryptoParameters parameters) {
            encrypted.setNativeCryptoParameters(parameters);
        }
    }
}
