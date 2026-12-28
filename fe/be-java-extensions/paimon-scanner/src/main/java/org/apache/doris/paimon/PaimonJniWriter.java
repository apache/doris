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

package org.apache.doris.paimon;

import org.apache.doris.jni.spi.JniWriter;
import org.apache.doris.jni.spi.ThreadContextClassLoader;
import org.apache.doris.jni.spi.vec.VectorTable;
import org.apache.doris.kerberos.PreExecutionAuthenticator;
import org.apache.doris.kerberos.PreExecutionAuthenticatorCache;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.CDataDictionaryProvider;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.crosspartition.IndexBootstrap;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.index.BucketAssigner;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.index.SimpleHashBucketAssigner;
import org.apache.paimon.memory.MemoryPoolFactory;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.InnerTableCommit;
import org.apache.paimon.table.sink.PartitionKeyExtractor;
import org.apache.paimon.table.sink.RowPartitionKeyExtractor;
import org.apache.paimon.table.sink.SinkRecord;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.utils.ExecutorThreadFactory;
import org.apache.paimon.utils.RowKindFilter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.UnaryOperator;

/**
 * JNI entry point for Paimon write operations.
 *
 * <p>Called from C++ ({@code JniPaimonWriter}) via JNI. One instance per BE pipeline
 * fragment (one per {@code PaimonTableWriter}). Data path:
 *
 * <pre>
 *   C++ Block → Arrow RecordBatch → Arrow C Data Interface
 *   → PaimonJniWriter.writeArrow(arrayAddress, schemaAddress)
 *   → zero-copy VectorSchemaRoot view
 *   → PaimonArrowBatchAdapter (Arrow-backed Paimon columnar row)
 *   → PaimonWriteSchema.tableRow() (canonical table-schema order)
 *   → Paimon SDK bucket assignment and table write
 * </pre>
 *
 * <p>Commit path:
 *
 * <pre>
 *   PaimonTableWriter::close() → JNI → PaimonJniWriter.prepareCommit()
 *   → TableWriteImpl.prepareCommit()
 *   → PaimonCommitCodec.encode() → DPCM-framed byte[][]
 *   → C++ collects TPaimonCommitMessage[] → RPC to FE → PaimonTransaction
 * </pre>
 */
public class PaimonJniWriter extends JniWriter {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonJniWriter.class);
    private static final int APPEND_ONLY_WRITER_MIN_PAGES = 1;
    private static final int MERGE_TREE_WRITER_MIN_PAGES = 3;
    private static final long COMPACTION_CLOSE_TIMEOUT_SECONDS = 60;

    private final PaimonCommitCodec commitCodec = new PaimonCommitCodec();

    private BufferAllocator allocator;
    private PreExecutionAuthenticator preExecutionAuthenticator;
    private PaimonArrowBatchAdapter arrowAdapter;

    private PaimonWriteSchema writeSchema;
    private FileStoreTable table;
    private TableWriteImpl<?> writer;
    private DorisIOManager ioManager;
    private ExecutorService compactionExecutor;
    private long commitIdentifier;
    private String commitUser;
    private BucketMode bucketMode;
    private BucketAssigner hashBucketAssigner;
    private PartitionKeyExtractor<InternalRow> dynamicBucketExtractor;
    private GlobalIndexAssigner globalIndexAssigner;
    private boolean fullCompactionChangelog;
    private final Set<PartitionBucket> fullCompactionBuckets = new HashSet<>();
    private List<CommitMessage> preparedCommitMessages = Collections.emptyList();
    private boolean sdkCloseFailed;

    public PaimonJniWriter() {
        this(0, Collections.emptyMap());
    }

    public PaimonJniWriter(int batchSize, Map<String, String> params) {
        super(batchSize, params);
        // Imported C Data vectors reference Doris-owned buffers; this allocator owns only Arrow's
        // Java-side views and metadata. Physical buffers remain charged to the C++ Arrow memory
        // pool until the synchronous writeArrow call returns.
        this.allocator = new RootAllocator(Long.MAX_VALUE);
    }

    // ────────────────────────────────────────────────────────────
    // JNI entry points (called from C++)
    // ────────────────────────────────────────────────────────────

    /**
     * Initialize the writer. Called once per BE pipeline fragment via JNI.
     *
     * <p>This method:
     * <ol>
     *   <li>Reconstructs the target Paimon {@link FileStoreTable} from metadata pinned by FE.</li>
     *   <li>Creates a {@link PaimonWriteSchema} which normalizes Doris input
     *       columns to the table-schema row layout.</li>
     *   <li>Opens one Paimon SDK writer session.</li>
     * </ol>
     *
     * @param tableDescriptor Thrift table descriptor pinned by FE
     * @param hadoopConfig   filesystem and authentication configuration
     * @param columnNames    output column names in the order produced by BE
     * @param transactionId  Doris external transaction identifier
     * @param commitUser     Paimon commit user shared with the FE committer
     * @param overwrite      whether this is an overwrite write
     * @param changelogWrite whether the first input column contains a row change operation
     * @param timeZone       normalized Doris session timezone used for Paimon LTZ values
     * @param nativePageMemoryLimitBytes maximum Doris-managed Paimon page memory
     * @param nativeMemoryManager opaque BE manager used to allocate tracked native pages
     * @param nativeSpillSession opaque managed spill session used for capacity and I/O accounting
     */
    public void open(byte[] tableDescriptor, Map<String, String> hadoopConfig,
                     String[] columnNames, long transactionId, String commitUser,
                     boolean overwrite, boolean changelogWrite, String timeZone,
                     long nativePageMemoryLimitBytes, long nativeMemoryManager,
                     long nativeSpillSession) throws Exception {
        try (ThreadContextClassLoader ignored =
                new ThreadContextClassLoader(getClass().getClassLoader())) {
            if (nativePageMemoryLimitBytes <= 0) {
                throw new IllegalArgumentException(
                        "PaimonJniWriter requires a positive native page memory limit");
            }
            if (nativeMemoryManager == 0) {
                throw new IllegalArgumentException(
                        "PaimonJniWriter requires a native memory manager");
            }
            this.preExecutionAuthenticator = PreExecutionAuthenticatorCache.getAuthenticator(hadoopConfig);
            preExecutionAuthenticator.execute(() -> {
                try {
                    FileStoreTable table = PaimonTableDescriptor.resolve(tableDescriptor, hadoopConfig);
                    LOG.info("PaimonJniWriter opening: table={}, columns={}",
                            table.fullName(), columnNames != null ? columnNames.length : 0);
                    this.commitIdentifier = transactionId;
                    this.table = table;
                    this.commitUser = commitUser;
                    this.bucketMode = table.bucketMode();

                    CoreOptions coreOptions = CoreOptions.fromMap(table.options());
                    PaimonWriteSchema.OrcFiles orcFiles = PaimonWriteSchema.orcFiles(table.options());
                    boolean writesOrc = PaimonTimestampWriteGuard.writesOrc(
                            coreOptions, !table.primaryKeys().isEmpty());
                    this.writeSchema = PaimonWriteSchema.create(table.rowType(), columnNames, changelogWrite,
                            PaimonWriteSchema.charPadding(table.options()), coreOptions.rowkindField().orElse(null),
                            table.primaryKeys(), table.partitionKeys(), orcFiles, overwrite,
                            new PaimonTimestampWriteGuard(table.rowType(), writesOrc, RowKindFilter.of(coreOptions)));
                    this.arrowAdapter = new PaimonArrowBatchAdapter(
                            writeSchema.inputType(), ZoneId.of(timeZone), allocator);
                    validateWriteColumnsForMergeEngine(
                            columnNames.length - (changelogWrite ? 1 : 0), coreOptions);
                    this.fullCompactionChangelog =
                            !coreOptions.writeOnly()
                                    && coreOptions.changelogProducer()
                                    == CoreOptions.ChangelogProducer.FULL_COMPACTION;
                    openFileStoreWriter(
                            table,
                            commitUser,
                            overwrite,
                            coreOptions,
                            nativePageMemoryLimitBytes,
                            nativeMemoryManager,
                            nativeSpillSession);
                    return null;
                } catch (Throwable t) {
                    try {
                        closeResources();
                    } catch (Throwable closeFailure) {
                        t.addSuppressed(closeFailure);
                    }
                    throw new RuntimeException("PaimonJniWriter open failed", t);
                }
            });
        }
    }

    /** Return the exact Arrow schema derived from the pinned Paimon input type. */
    public byte[] getArrowSchema() {
        if (arrowAdapter == null) {
            throw new IllegalStateException("PaimonJniWriter is not open");
        }
        return arrowAdapter.serializedArrowSchema();
    }

    /**
     * Import and synchronously consume one C++ Arrow RecordBatch through the C Data Interface.
     *
     * <p>The native structs are valid only for this call. Import transfers the ArrowArray release
     * callbacks into Java. Closing the imported root releases the exported C++ buffers after Paimon
     * has consumed every row; the native caller releases only callbacks left by a partial import.
     */
    public void writeArrow(long arrayAddress, long schemaAddress) throws Exception {
        try (ThreadContextClassLoader ignored =
                new ThreadContextClassLoader(getClass().getClassLoader())) {
            preExecutionAuthenticator.execute(() -> {
                try (ArrowArray array = ArrowArray.wrap(arrayAddress);
                        ArrowSchema schema = ArrowSchema.wrap(schemaAddress);
                        CDataDictionaryProvider dictionaries = new CDataDictionaryProvider();
                        VectorSchemaRoot root = Data.importVectorSchemaRoot(
                                allocator, array, schema, dictionaries)) {
                    writeBatch(root);
                    ioManager.reconcileDirectFileGrowth();
                    return null;
                } catch (Throwable t) {
                    throw new RuntimeException("PaimonJniWriter C Data write failed", t);
                }
            });
        }
    }

    /**
     * Prepare commit: flush all in-memory data, close files, and serialize commit
     * messages for the FE coordinator.
     *
     * <p>Flushes and collects Paimon {@link CommitMessage}s, then encodes them via
     * {@link PaimonCommitCodec} into DPCM-framed byte chunks that are forwarded to
     * FE through the BE.
     *
     * @return byte[][]  each element is a DPCM-framed serialized CommitMessage chunk
     */
    public byte[][] prepareCommit() throws Exception {
        try (ThreadContextClassLoader ignored =
                new ThreadContextClassLoader(getClass().getClassLoader())) {
            return preExecutionAuthenticator.execute(() -> {
                try {
                    List<CommitMessage> messages = prepareCommitMessages();
                    ioManager.reconcileDirectFileGrowth();
                    if (messages.isEmpty()) {
                        LOG.info("PaimonJniWriter prepareCommit: empty");
                        return new byte[0][];
                    }
                    LOG.info("PaimonJniWriter prepareCommit: {} messages", messages.size());
                    return commitCodec.encode(messages);
                } catch (Throwable t) {
                    throw new RuntimeException("PaimonJniWriter prepareCommit failed", t);
                }
            });
        }
    }

    /**
     * Abort: discard all written data files and close the SDK writer.
     * Called from C++ when write or prepareCommit fails.
     */
    public void abort() throws Exception {
        try (ThreadContextClassLoader ignored =
                new ThreadContextClassLoader(getClass().getClassLoader())) {
            try {
                if (preExecutionAuthenticator != null) {
                    preExecutionAuthenticator.execute(() -> {
                        abortWriter();
                        return null;
                    });
                } else {
                    abortWriter();
                }
            } catch (Exception e) {
                LOG.error("PaimonJniWriter abort failed", e);
                throw e;
            }
        }
    }

    @Override
    protected void openInternal() {
        throw new UnsupportedOperationException(
                "Paimon writer requires its Arrow-specific open entry point");
    }

    @Override
    protected void writeInternal(VectorTable inputTable) {
        throw new UnsupportedOperationException(
                "Paimon writer requires its Arrow C Data write entry point");
    }

    /** Close: release all resources through the shared JNI writer lifecycle. */
    @Override
    protected void closeInternal() throws IOException {
        try {
            if (preExecutionAuthenticator != null) {
                preExecutionAuthenticator.execute(() -> {
                    closeResources();
                    return null;
                });
            } else {
                closeResources();
            }
        } catch (Exception e) {
            LOG.warn("PaimonJniWriter close error", e);
            if (e instanceof IOException) {
                throw (IOException) e;
            }
            throw new IOException("PaimonJniWriter close failed", e);
        }
    }

    /** Whether a failed close may have left an SDK task using Doris native callbacks. */
    public boolean hasUnresolvedNativeCallbacks() {
        return sdkCloseFailed;
    }

    // ────────────────────────────────────────────────────────────
    // Initialization helpers
    // ────────────────────────────────────────────────────────────

    private void openFileStoreWriter(FileStoreTable table, String commitUser, boolean overwrite,
            CoreOptions coreOptions, long nativePageMemoryLimitBytes,
            long nativeMemoryManager, long nativeSpillSession) throws Exception {
        writer = table.newWrite(commitUser);
        compactionExecutor = Executors.newSingleThreadExecutor(
                new ExecutorThreadFactory("doris-paimon-compaction"));
        writer.withCompactExecutor(compactionExecutor);
        if (overwrite) {
            writer.withIgnorePreviousFiles(true);
        }
        openMemoryResources(table, coreOptions, nativePageMemoryLimitBytes,
                nativeMemoryManager, nativeSpillSession);
        openDynamicBucketAssigner(table, commitUser, overwrite, coreOptions,
                nativePageMemoryLimitBytes);
    }

    private void validateWriteColumnsForMergeEngine(int writeColumnCount, CoreOptions coreOptions) {
        if (writeColumnCount == table.rowType().getFieldCount() || table.primaryKeys().isEmpty()) {
            return;
        }

        CoreOptions.MergeEngine mergeEngine = coreOptions.mergeEngine();
        if (mergeEngine != CoreOptions.MergeEngine.PARTIAL_UPDATE) {
            throw new UnsupportedOperationException(
                    "Paimon primary-key partial-column write requires "
                            + "merge-engine=partial-update, but table uses merge-engine="
                            + mergeEngine);
        }
    }

    private void openMemoryResources(
            FileStoreTable table,
            CoreOptions coreOptions,
            long nativePageMemoryLimitBytes,
            long nativeMemoryManager,
            long nativeSpillSession) throws Exception {
        int pageSize = coreOptions.pageSize();
        long writeBufferSize = coreOptions.writeBufferSize();
        // Paimon creates merge-tree bucket writers lazily on the first write. Their
        // SortBufferWriteBuffer requires three pages at construction time, so reject a permanent
        // per-writer capacity shortage during open instead of failing nondeterministically when a
        // particular bucket first receives a row. Paimon's MemoryPoolFactory shares these pages
        // among bucket owners; the requirement is three pages per Doris writer, not per bucket.
        long effectivePoolLimit = validateAndGetMemoryPoolLimit(writeBufferSize,
                nativePageMemoryLimitBytes, pageSize, !table.primaryKeys().isEmpty());
        DorisMemorySegmentPool memorySegmentPool =
                new DorisMemorySegmentPool(effectivePoolLimit, pageSize, nativeMemoryManager);
        MemoryPoolFactory memoryPoolFactory = new MemoryPoolFactory(memorySegmentPool);
        writer.withMemoryPoolFactory(memoryPoolFactory);
        LOG.info("Paimon writer uses Doris-managed memory pool: limit={} bytes, pageSize={}",
                memoryPoolFactory.totalBufferSize(), pageSize);

        // All Paimon temporary files, including lookup and clustering files written directly by
        // Paimon, use the same Doris-managed directory. DorisIOManager requests that directory only
        // on its first actual use, so a memory-only writer does not depend on spill storage.
        ioManager = DorisIOManager.create(nativeSpillSession);
        writer.withIOManager(ioManager);
        LOG.info("Paimon writer uses a lazy Doris-managed spill session");
    }

    static long validateAndGetMemoryPoolLimit(long writeBufferSize,
            long nativePageMemoryLimitBytes, int pageSize, boolean mergeTreeWriter) {
        long effectivePoolLimit = Math.min(writeBufferSize, nativePageMemoryLimitBytes);
        int requiredPages = mergeTreeWriter
                ? MERGE_TREE_WRITER_MIN_PAGES
                : APPEND_ONLY_WRITER_MIN_PAGES;
        long availablePages = effectivePoolLimit / pageSize;
        if (availablePages < requiredPages) {
            String writerType = mergeTreeWriter ? "merge-tree" : "append-only";
            throw new IllegalArgumentException("Paimon " + writerType
                    + " writer requires at least " + requiredPages
                    + " memory pages, but the effective pool contains " + availablePages
                    + " pages: effectivePoolLimit=" + effectivePoolLimit
                    + ", pageSize=" + pageSize
                    + ", writeBufferSize=" + writeBufferSize
                    + ", nativePageMemoryLimitBytes=" + nativePageMemoryLimitBytes
                    + ". Increase the query memory limit, reduce sink parallelism, or adjust "
                    + "paimon_jni_writer_memory_pool_limit_bytes, write-buffer-size, or page-size");
        }
        return effectivePoolLimit;
    }

    private void openDynamicBucketAssigner(FileStoreTable table, String commitUser,
            boolean overwrite, CoreOptions coreOptions, long writerMemoryLimitBytes) throws Exception {
        switch (bucketMode) {
            case HASH_DYNAMIC:
                openHashDynamicBucketAssigner(table, commitUser, overwrite, coreOptions);
                break;
            case KEY_DYNAMIC:
                openKeyDynamicBucketAssigner(table, writerMemoryLimitBytes);
                break;
            default:
                // Fixed, unaware and postpone modes route through TableWrite.write(row).
                break;
        }
    }

    private void openHashDynamicBucketAssigner(FileStoreTable table, String commitUser,
            boolean overwrite, CoreOptions coreOptions) {
        dynamicBucketExtractor = new RowPartitionKeyExtractor(table.schema());
        if (overwrite) {
            hashBucketAssigner =
                    new SimpleHashBucketAssigner(
                            1,
                            0,
                            coreOptions.dynamicBucketTargetRowNum(),
                            coreOptions.dynamicBucketMaxBuckets());
            return;
        }

        hashBucketAssigner =
                new HashBucketAssigner(
                        table.snapshotManager(),
                        commitUser,
                        table.store().newIndexFileHandler(),
                        1,
                        1,
                        0,
                        coreOptions.dynamicBucketTargetRowNum(),
                        coreOptions.dynamicBucketMaxBuckets());
    }

    private void openKeyDynamicBucketAssigner(FileStoreTable table,
            long writerMemoryLimitBytes) throws Exception {
        globalIndexAssigner = new GlobalIndexAssigner(table, writerMemoryLimitBytes);
        globalIndexAssigner.open(1, 0, this::writeAssignedRow);
        // The index has to hold the stored keys as the rows written carry them, which ORC does not give back.
        UnaryOperator<InternalRow> bootstrapKeyPadder = writeSchema.bootstrapKeyPadder(table.schema());
        new IndexBootstrap(table).bootstrap(
                1, 0, row -> bootstrapGlobalIndexKey(bootstrapKeyPadder.apply(row)));
        globalIndexAssigner.finishBootstrap();
    }

    // ────────────────────────────────────────────────────────────
    // Data writing
    // ────────────────────────────────────────────────────────────

    private void writeBatch(VectorSchemaRoot root) throws Exception {
        int rowCount = root.getRowCount();
        if (rowCount == 0) {
            return;
        }
        // The adapter exposes imported Arrow vectors directly as a Paimon columnar row. Only the
        // table-layout row is materialized; there is no decoded Arrow copy or Object[][] batch.
        PaimonArrowBatchAdapter.Rows rows = arrowAdapter.rows(root);
        for (int r = 0; r < rowCount; r++) {
            InternalRow row = writeSchema.tableRow(rows.row(r));
            switch (bucketMode) {
                case HASH_DYNAMIC:
                    writeHashDynamicRow(row);
                    break;
                case KEY_DYNAMIC:
                    globalIndexAssigner.processInput(row);
                    break;
                default:
                    writeRow(row);
                    break;
            }
        }
    }

    private void writeHashDynamicRow(InternalRow row) throws Exception {
        int bucket =
                hashBucketAssigner.assign(
                        dynamicBucketExtractor.partition(row),
                        dynamicBucketExtractor.trimmedPrimaryKey(row).hashCode());
        writeRow(row, bucket);
    }

    private void writeAssignedRow(InternalRow row, Integer bucket) {
        try {
            writeRow(row, bucket);
        } catch (Exception e) {
            throw new RuntimeException("Failed to write Paimon key-dynamic bucket row", e);
        }
    }

    private void bootstrapGlobalIndexKey(InternalRow row) {
        try {
            globalIndexAssigner.bootstrapKey(row);
        } catch (Exception e) {
            throw new RuntimeException("Failed to bootstrap Paimon key-dynamic index", e);
        }
    }

    private void writeRow(InternalRow row) throws Exception {
        writeSchema.checkTimestamps(row);
        if (!fullCompactionChangelog) {
            writer.write(row);
            return;
        }

        trackFullCompactionBucket(writer.writeAndReturn(row));
    }

    private void writeRow(InternalRow row, int bucket) throws Exception {
        // Global index assignment can discard a move or restore the previous partition,
        // changing even rowkind.field. Validate only what reaches the SDK.
        writeSchema.checkTimestamps(row);
        if (!fullCompactionChangelog) {
            writer.write(row, bucket);
            return;
        }

        trackFullCompactionBucket(writer.writeAndReturn(row, bucket));
    }

    private void trackFullCompactionBucket(SinkRecord sinkRecord) {
        if (sinkRecord == null) {
            return;
        }
        fullCompactionBuckets.add(
                new PartitionBucket(
                        sinkRecord.partition().copy(), sinkRecord.bucket()));
    }

    // ────────────────────────────────────────────────────────────
    // Resource management
    // ────────────────────────────────────────────────────────────

    private void closeResources() throws Exception {
        FileStoreTable preparedTable = table;
        String preparedCommitUser = commitUser;
        List<CommitMessage> messages = preparedCommitMessages;
        try {
            closeWriter();
        } catch (Exception closeFailure) {
            abortPreparedAfterCompletedClose(preparedTable, preparedCommitUser, messages, closeFailure);
            throw closeFailure;
        } finally {
            writeSchema = null;
            arrowAdapter = null;
            if (allocator != null) {
                try {
                    allocator.close();
                } catch (Exception allocatorFailure) {
                    abortPreparedAfterCompletedClose(
                            preparedTable, preparedCommitUser, messages, allocatorFailure);
                    throw allocatorFailure;
                } finally {
                    allocator = null;
                }
            }
        }
    }

    private void abortPreparedAfterCompletedClose(FileStoreTable preparedTable,
            String preparedCommitUser, List<CommitMessage> messages, Exception closeFailure) {
        if (sdkCloseFailed || messages.isEmpty()) {
            // An unresolved SDK task can still write these files. Keep them for reconciliation.
            return;
        }
        try (InnerTableCommit committer = preparedTable.newCommit(preparedCommitUser)) {
            committer.abort(messages);
        } catch (Exception abortFailure) {
            closeFailure.addSuppressed(abortFailure);
        }
    }

    private List<CommitMessage> prepareCommitMessages() throws Exception {
        if (writer == null) {
            throw new IllegalStateException("Paimon writer is not open");
        }
        prepareDynamicBucketCommit();
        submitFullCompaction();
        List<CommitMessage> messages = commitIdentifier > 0
                ? writer.prepareCommit(true, commitIdentifier)
                : writer.prepareCommit();
        preparedCommitMessages = new ArrayList<>(messages);
        return messages;
    }

    private void prepareDynamicBucketCommit() throws Exception {
        if (hashBucketAssigner != null) {
            hashBucketAssigner.prepareCommit(commitIdentifier);
        }
    }

    private void submitFullCompaction() throws Exception {
        if (!fullCompactionChangelog || fullCompactionBuckets.isEmpty()) {
            return;
        }
        LOG.info("PaimonJniWriter submitting full compaction for {} buckets",
                fullCompactionBuckets.size());
        Iterator<PartitionBucket> iterator = fullCompactionBuckets.iterator();
        while (iterator.hasNext()) {
            PartitionBucket partitionBucket = iterator.next();
            writer.compact(partitionBucket.partition, partitionBucket.bucket, true);
            iterator.remove();
        }
    }

    private void closeWriter() throws Exception {
        if (sdkCloseFailed) {
            throw new IllegalStateException(
                    "A previous Paimon SDK close failed; native memory cannot be released safely");
        }
        Exception lifecycleFailure = closeResource(writer, null);
        Exception compactionFailure = closeCompactionExecutor();
        if (compactionFailure != null) {
            lifecycleFailure = appendFailure(lifecycleFailure, compactionFailure);
            // The task may still reference Doris-backed memory and spill files. Leave all dependent
            // Java resources reachable and open; the native backend will retain their handles.
            sdkCloseFailed = true;
            throw lifecycleFailure;
        }
        lifecycleFailure = closeResource(globalIndexAssigner, lifecycleFailure);
        Exception cleanupFailure = closeResource(ioManager, null);
        boolean physicalCleanupFailure =
                cleanupFailure instanceof DorisIOManager.SpillDirectoryCleanupException;
        if (cleanupFailure != null && !physicalCleanupFailure) {
            lifecycleFailure = appendFailure(lifecycleFailure, cleanupFailure);
        }
        if (lifecycleFailure != null) {
            if (physicalCleanupFailure) {
                lifecycleFailure.addSuppressed(cleanupFailure);
            }
            sdkCloseFailed = true;
            throw lifecycleFailure;
        }
        clearWriterState();
        if (physicalCleanupFailure) {
            // The QueryContext owns the parent spill directory and its GC retry path. Failure to
            // eagerly remove Paimon's nested directory is not evidence that Java tasks still hold
            // native memory, so it must not fence every later Paimon writer on this BE.
            LOG.warn("Failed to eagerly clean a Paimon spill directory; Doris spill GC will retry",
                    cleanupFailure);
        }
    }

    private static Exception closeResource(AutoCloseable resource, Exception previousFailure) {
        if (resource == null) {
            return previousFailure;
        }
        try {
            resource.close();
        } catch (Exception closeFailure) {
            if (previousFailure == null) {
                return closeFailure;
            }
            previousFailure.addSuppressed(closeFailure);
        }
        return previousFailure;
    }

    private Exception closeCompactionExecutor() {
        if (compactionExecutor == null) {
            return null;
        }
        ExecutorService executor = compactionExecutor;
        compactionExecutor = null;
        executor.shutdownNow();
        try {
            if (!executor.awaitTermination(COMPACTION_CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                IllegalStateException failure = new IllegalStateException(
                        "Paimon compaction did not stop within "
                                + COMPACTION_CLOSE_TIMEOUT_SECONDS + " seconds");
                return failure;
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return e;
        }
        return null;
    }

    private static Exception appendFailure(Exception previousFailure, Exception failure) {
        if (previousFailure == null) {
            return failure;
        }
        previousFailure.addSuppressed(failure);
        return previousFailure;
    }

    private void clearWriterState() {
        writer = null;
        table = null;
        commitIdentifier = 0;
        commitUser = null;
        bucketMode = null;
        hashBucketAssigner = null;
        dynamicBucketExtractor = null;
        globalIndexAssigner = null;
        ioManager = null;
        fullCompactionChangelog = false;
        fullCompactionBuckets.clear();
        preparedCommitMessages = Collections.emptyList();
    }

    private void abortWriter() throws Exception {
        try {
            List<CommitMessage> messages = preparedCommitMessages;
            if (messages.isEmpty() && writer != null) {
                messages = prepareCommitMessages();
            }
            if (!messages.isEmpty()) {
                InnerTableCommit committer = table.newCommit(commitUser);
                try {
                    committer.abort(messages);
                } finally {
                    committer.close();
                }
            }
        } finally {
            closeWriter();
        }
    }

    // ────────────────────────────────────────────────────────────
    // Utilities
    // ────────────────────────────────────────────────────────────

    static native ByteBuffer allocatePaimonMemoryPage(long nativeMemoryManager, int bytes);

    static native String[] getPaimonSpillDirectories(long nativeSpillSession)
            throws IOException;

    static native void reservePaimonSpill(long nativeSpillSession, String path, long bytes)
            throws IOException;

    static native void updatePaimonSpillAccounting(
            long nativeSpillSession, String path,
            long currentBytesDelta, long writeBytes, long readBytes);

    private static class PartitionBucket {
        private final BinaryRow partition;
        private final int bucket;

        private PartitionBucket(BinaryRow partition, int bucket) {
            this.partition = partition;
            this.bucket = bucket;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }
            if (!(other instanceof PartitionBucket)) {
                return false;
            }
            PartitionBucket that = (PartitionBucket) other;
            return bucket == that.bucket && partition.equals(that.partition);
        }

        @Override
        public int hashCode() {
            return Objects.hash(partition, bucket);
        }
    }

}
