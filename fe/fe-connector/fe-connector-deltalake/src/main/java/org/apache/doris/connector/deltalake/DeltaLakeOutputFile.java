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

import io.delta.kernel.defaults.engine.fileio.OutputFile;
import io.delta.kernel.defaults.engine.fileio.PositionOutputStream;
import io.delta.kernel.utils.CloseableIterator;
import org.apache.hadoop.fs.ChecksumFileSystem;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FSDataOutputStreamBuilder;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.s3a.AWSServiceIOException;
import org.apache.hadoop.fs.s3a.RemoteFileChangedException;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.UUID;

/** Kernel output using the authenticated Hadoop clients owned by this catalog. */
final class DeltaLakeOutputFile implements OutputFile {
    private static final Runnable NO_RELEASE = () -> { };

    private final DeltaLakeFileIO io;
    private final String path;

    DeltaLakeOutputFile(DeltaLakeFileIO io, String path) {
        this.io = io;
        this.path = path;
    }

    @Override
    public String path() {
        return path;
    }

    @Override
    public PositionOutputStream create(boolean atomicWrite) throws IOException {
        // Kernel allows both forms to replace an existing file. An atomic stream publishes only on close.
        return create(atomicWrite, NO_RELEASE);
    }

    PositionOutputStream create(boolean atomicWrite, Runnable release) throws IOException {
        return open(atomicWrite, true, release);
    }

    @Override
    public void writeAtomically(CloseableIterator<String> lines, boolean overwrite) throws IOException {
        writeFrom(lines, (data, stream) -> {
            while (data.hasNext()) {
                stream.write(data.next().getBytes(StandardCharsets.UTF_8));
                stream.write('\n');
            }
        }, overwrite);
    }

    void copyFrom(InputStream source, boolean overwrite) throws IOException {
        writeFrom(source, InputStream::transferTo, overwrite);
    }

    private interface Write<T> {
        void write(T source, OutputStream destination) throws IOException;
    }

    private <T extends Closeable> void writeFrom(T source, Write<T> write, boolean overwrite) throws IOException {
        PendingWrite pending = null;
        try (source) {
            pending = open(true, overwrite, NO_RELEASE);
            write.write(source, pending);
        } catch (IOException | RuntimeException | Error e) {
            // A failed iterator, read or source close must not publish the successfully written prefix.
            if (pending != null) {
                pending.abort(e);
            }
            throw e;
        }
        pending.close();
    }

    private PendingWrite open(boolean atomicWrite, boolean overwrite, Runnable release) throws IOException {
        Path file = new Path(path);
        FileSystem fs = io.fileSystem(file);
        Path target = fs.makeQualified(file);
        String scheme = target.toUri().getScheme();
        boolean s3 = "s3".equalsIgnoreCase(scheme) || "s3a".equalsIgnoreCase(scheme);
        if (atomicWrite && !s3 && !"file".equalsIgnoreCase(scheme) && !"hdfs".equalsIgnoreCase(scheme)) {
            throw new IOException("Atomic Delta writes are unsupported for filesystem " + scheme);
        }

        // S3A PUT (or CompleteMultipartUpload) is the publication point. Local/HDFS require staging.
        Path tmp = atomicWrite && !s3
                ? new Path(target.getParent(), "." + target.getName() + "." + UUID.randomUUID() + ".tmp") : null;
        FSDataOutputStream stream;
        try {
            if (tmp != null) {
                // Do not publish a separate LocalFileSystem checksum alongside the payload.
                FileSystem writer = "file".equalsIgnoreCase(scheme) && fs instanceof ChecksumFileSystem
                        ? ((ChecksumFileSystem) fs).getRawFileSystem() : fs;
                stream = writer.create(tmp, false);
            } else if (s3 && !overwrite) {
                FSDataOutputStreamBuilder<?, ?> builder = fs.createFile(target);
                stream = builder.recursive().overwrite(false)
                        .must("fs.option.create.conditional.overwrite", true).build();
            } else {
                stream = fs.create(target, overwrite);
            }
        } catch (IOException e) {
            throw conflict(target, overwrite, e);
        }
        return new PendingWrite(fs, target, tmp, stream, overwrite, s3, release);
    }

    private static IOException conflict(Path target, boolean overwrite, IOException error) {
        if (!overwrite) {
            for (Throwable cause = error; cause != null; cause = cause.getCause()) {
                if (cause instanceof org.apache.hadoop.fs.FileAlreadyExistsException
                        || cause instanceof RemoteFileChangedException
                        || (cause instanceof AWSServiceIOException
                                && isS3CommitConflict((AWSServiceIOException) cause))) {
                    FileAlreadyExistsException exists = new FileAlreadyExistsException(target.toString());
                    exists.initCause(error);
                    return exists;
                }
            }
        }
        return error;
    }

    private static boolean isS3CommitConflict(AWSServiceIOException error) {
        if (error.statusCode() != 409) {
            return error.statusCode() == 412;
        }
        // Hadoop is parent-first, but the plugin has its own AWS SDK. Linking to the SDK return
        // type of awsErrorDetails() here would fail when the two loaders have different copies.
        try {
            Method detailsGetter = AWSServiceIOException.class.getMethod("awsErrorDetails");
            Object details = detailsGetter.invoke(error);
            return details != null && "ConditionalRequestConflict".equals(
                    detailsGetter.getReturnType().getMethod("errorCode").invoke(details));
        } catch (ReflectiveOperationException e) {
            // Preserve the original storage error if its service code cannot be read.
            error.addSuppressed(e);
            return false;
        }
    }

    @FunctionalInterface
    private interface Operation {
        void run() throws IOException;
    }

    private final class PendingWrite extends PositionOutputStream {
        private final FileSystem fs;
        private final Path target;
        private final Path tmp;
        private final FSDataOutputStream stream;
        private final boolean overwrite;
        private final boolean s3;
        private final Runnable release;
        private boolean closed;

        PendingWrite(FileSystem fs, Path target, Path tmp, FSDataOutputStream stream, boolean overwrite, boolean s3,
                Runnable release) {
            this.fs = fs;
            this.target = target;
            this.tmp = tmp;
            this.stream = stream;
            this.overwrite = overwrite;
            this.s3 = s3;
            this.release = release;
        }

        @Override
        public long getPos() {
            return stream.getPos();
        }

        @Override
        public void write(int value) throws IOException {
            perform(() -> stream.write(value));
        }

        @Override
        public void write(byte[] data) throws IOException {
            perform(() -> stream.write(data));
        }

        @Override
        public void write(byte[] data, int offset, int length) throws IOException {
            perform(() -> stream.write(data, offset, length));
        }

        @Override
        public void flush() throws IOException {
            perform(stream::flush);
        }

        private void perform(Operation action) throws IOException {
            if (closed) {
                throw new IOException("Delta output stream is closed: " + target);
            }
            try {
                action.run();
            } catch (IOException e) {
                abort(e);
                throw conflict(target, overwrite, e);
            } catch (RuntimeException | Error e) {
                abort(e);
                throw e;
            }
        }

        @Override
        public void close() throws IOException {
            if (closed) {
                return;
            }
            closed = true;
            try {
                stream.close();
                if (tmp != null) {
                    publish();
                }
            } catch (IOException e) {
                discardTemporary(e);
                throw conflict(target, overwrite, e);
            } catch (RuntimeException | Error e) {
                discardTemporary(e);
                throw e;
            } finally {
                release.run();
            }
        }

        private void publish() throws IOException {
            if ("hdfs".equalsIgnoreCase(target.toUri().getScheme())) {
                // Dispatch to DistributedFileSystem's rename2 RPC. No exists/delete window.
                FileUtil.rename(fs, tmp, target, overwrite ? Options.Rename.OVERWRITE : Options.Rename.NONE);
            } else {
                io.authenticated(() -> {
                    java.nio.file.Path targetPath = Paths.get(target.toUri());
                    java.nio.file.Path tmpPath = Paths.get(tmp.toUri());
                    if (overwrite) {
                        if (fs instanceof ChecksumFileSystem) {
                            // Readers may still find a sidecar left by a previous Hadoop writer.
                            Path checksum = ((ChecksumFileSystem) fs).getChecksumFile(target);
                            Files.deleteIfExists(Paths.get(checksum.toUri()));
                        }
                        Files.move(tmpPath, targetPath, StandardCopyOption.ATOMIC_MOVE,
                                StandardCopyOption.REPLACE_EXISTING);
                    } else {
                        Files.createLink(targetPath, tmpPath);
                        Files.delete(tmpPath);
                    }
                    return null;
                });
            }
        }

        private void abort(Throwable failure) {
            if (closed) {
                return;
            }
            closed = true;
            try {
                if (s3) {
                    // Closing here would PUT the buffered prefix or complete an unfinished multipart upload.
                    IOException cleanup = stream.abort().anyCleanupException();
                    if (cleanup != null) {
                        failure.addSuppressed(cleanup);
                    }
                } else {
                    stream.close();
                }
            } catch (IOException | RuntimeException cleanup) {
                if (cleanup != failure) {
                    failure.addSuppressed(cleanup);
                }
            }
            try {
                discardTemporary(failure);
            } finally {
                release.run();
            }
        }

        private void deleteTemporary() throws IOException {
            if (!fs.delete(tmp, false) && fs.exists(tmp)) {
                throw new IOException("Failed to delete temporary Delta file " + tmp);
            }
        }

        private void discardTemporary(Throwable failure) {
            if (tmp != null) {
                try {
                    deleteTemporary();
                } catch (IOException | RuntimeException cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
        }
    }
}
