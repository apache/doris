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

import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.defaults.engine.DefaultParquetHandler;
import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.defaults.engine.fileio.InputFile;
import io.delta.kernel.defaults.engine.fileio.OutputFile;
import io.delta.kernel.defaults.engine.fileio.PositionOutputStream;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/** Owns output resources even when Parquet aborts without closing its output stream. */
final class DeltaLakeParquetHandler extends DefaultParquetHandler {
    private final DeltaLakeFileIO io;

    DeltaLakeParquetHandler(DeltaLakeFileIO io) {
        super(io);
        this.io = io;
    }

    @Override
    public void writeParquetFileAtomically(String path, CloseableIterator<FilteredColumnarBatch> data)
            throws IOException {
        WriteScope scope = new WriteScope(true);
        InputView input = new InputView(data);
        try {
            try (data) {
                new DefaultParquetHandler(scope).writeParquetFileAtomically(path, input);
                if (!input.exhausted || input.failed || scope.pending == null || !scope.pending.isReady()) {
                    throw new IOException("Parquet write did not finish its input and seal output: " + path);
                }
            }
            scope.pending.commit();
        } catch (IOException | RuntimeException | Error failure) {
            scope.abort(failure);
            throw failure;
        }
    }

    @Override
    public CloseableIterator<DataFileStatus> writeParquetFiles(String path,
            CloseableIterator<FilteredColumnarBatch> data, List<Column> statsColumns) throws IOException {
        WriteScope scope = new WriteScope(false);
        CloseableIterator<DataFileStatus> written;
        try {
            written = new DefaultParquetHandler(scope).writeParquetFiles(path, new InputView(data), statsColumns);
        } catch (IOException | RuntimeException | Error failure) {
            scope.abort(failure);
            closeInput(data, failure);
            throw failure;
        }
        return new CloseableIterator<DataFileStatus>() {
            private boolean closed;

            private void failed(Throwable failure) {
                closed = true;
                scope.abort(failure);
                closeInput(data, failure);
            }

            @Override
            public boolean hasNext() {
                if (closed) {
                    return false;
                }
                try {
                    return written.hasNext();
                } catch (RuntimeException | Error failure) {
                    failed(failure);
                    throw failure;
                }
            }

            @Override
            public DataFileStatus next() {
                if (closed) {
                    throw new java.util.NoSuchElementException("Parquet iterator is closed");
                }
                try {
                    return written.next();
                } catch (RuntimeException | Error failure) {
                    failed(failure);
                    throw failure;
                }
            }

            @Override
            public void close() throws IOException {
                if (closed) {
                    return;
                }
                closed = true;
                try (data) {
                    written.close();
                } catch (IOException | RuntimeException | Error failure) {
                    scope.abort(failure);
                    throw failure;
                } finally {
                    if (scope.pending != null && !scope.pending.isFinished()) {
                        scope.abort(new IOException("Parquet iterator closed before completing its current output"));
                    }
                }
            }
        };
    }

    private static void closeInput(CloseableIterator<?> data, Throwable failure) {
        try {
            data.close();
        } catch (Throwable cleanup) {
            if (cleanup != failure) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    /** Kernel closes this view in finally. The operation owns the real input close and exception suppression. */
    private static final class InputView implements CloseableIterator<FilteredColumnarBatch> {
        private final CloseableIterator<FilteredColumnarBatch> data;
        private boolean exhausted;
        private boolean failed;

        InputView(CloseableIterator<FilteredColumnarBatch> data) {
            this.data = data;
        }

        @Override
        public boolean hasNext() {
            try {
                boolean more = data.hasNext();
                exhausted = !more;
                return more;
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        @Override
        public FilteredColumnarBatch next() {
            try {
                return data.next();
            } catch (RuntimeException | Error failure) {
                failed = true;
                throw failure;
            }
        }

        @Override
        public void close() {
            // The outer try-with-resources closes the real input exactly once.
        }
    }

    private final class WriteScope implements FileIO {
        private final boolean atomic;
        private DeltaLakeOutputFile.PendingWrite pending;
        private String outputPath;

        WriteScope(boolean atomic) {
            this.atomic = atomic;
        }

        void abort(Throwable failure) {
            if (pending != null) {
                try {
                    pending.abort(failure);
                } catch (Throwable cleanup) {
                    if (cleanup != failure) {
                        failure.addSuppressed(cleanup);
                    }
                }
            }
        }

        @Override
        public OutputFile newOutputFile(String path) {
            return new OutputFile() {
                @Override
                public String path() {
                    return path;
                }

                @Override
                public PositionOutputStream create(boolean atomicWrite) throws IOException {
                    if (pending != null && !pending.isFinished()) {
                        throw new IOException("Previous Parquet output has not finished: " + outputPath);
                    }
                    pending = io.openWrite(path, atomic, !atomic, atomic);
                    outputPath = path;
                    return pending;
                }

                @Override
                public void writeAtomically(CloseableIterator<String> lines, boolean overwrite) throws IOException {
                    io.newOutputFile(path).writeAtomically(lines, overwrite);
                }
            };
        }

        @Override
        public FileStatus getFileStatus(String path) throws IOException {
            // Kernel 4.4.1 constructs an unused DataFileStatus after sealing the single-file writer.
            // It uses empty statsColumns, so neither a HEAD/stat nor a footer reread is required here.
            return atomic && path.equals(outputPath) ? pending.status() : io.getFileStatus(path);
        }

        @Override
        public String resolvePath(String path) throws IOException {
            return atomic && path.equals(outputPath) ? pending.resolvedPath() : io.resolvePath(path);
        }

        @Override
        public CloseableIterator<FileStatus> listFrom(String path) throws IOException {
            return io.listFrom(path);
        }

        @Override
        public boolean mkdirs(String path) throws IOException {
            return io.mkdirs(path);
        }

        @Override
        public InputFile newInputFile(String path, long size) {
            return io.newInputFile(path, size);
        }

        @Override
        public boolean delete(String path) throws IOException {
            return io.delete(path);
        }

        @Override
        public Optional<String> getConf(String key) {
            return io.getConf(key);
        }

        @Override
        public void copyFileAtomically(String source, String destination, boolean overwrite) throws IOException {
            io.copyFileAtomically(source, destination, overwrite);
        }
    }
}
