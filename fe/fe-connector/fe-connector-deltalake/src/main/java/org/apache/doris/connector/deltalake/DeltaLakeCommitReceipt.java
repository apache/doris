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

import io.delta.kernel.commit.CatalogCommitter;
import io.delta.kernel.commit.CommitFailedException;
import io.delta.kernel.commit.CommitMetadata;
import io.delta.kernel.commit.CommitResponse;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.commit.PublishFailedException;
import io.delta.kernel.commit.PublishMetadata;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/** Exact-version evidence. A transport conflict alone is never proof that another writer won. */
final class DeltaLakeCommitReceipt {
    enum Verdict {
        OWN, OTHER, UNKNOWN
    }

    record Located(FileStatus file, String tableId) {
    }

    @FunctionalInterface
    interface Source {
        Located locate(Engine engine, long version) throws IOException;
    }

    record Probe(String addPath, String removePath, long deletionTimestamp, boolean create,
            Supplier<Set<String>> outputPaths, DeltaKernelCompat.RowChanges rowChanges) {
        Probe(String addPath, String removePath, long deletionTimestamp, boolean create,
                Supplier<Set<String>> outputPaths) {
            this(addPath, removePath, deletionTimestamp, create, outputPaths, null);
        }

        Probe(String addPath, String removePath, long deletionTimestamp, boolean create) {
            this(addPath, removePath, deletionTimestamp, create, () -> addPath == null ? Set.of() : Set.of(addPath));
        }

        Probe(String addPath, String removePath, long deletionTimestamp, boolean create, Set<String> outputPaths) {
            this(addPath, removePath, deletionTimestamp, create, () -> outputPaths);
        }

        static Probe metadata(boolean create) {
            return new Probe(null, null, -1, create);
        }
    }

    record LogicalFile(String path, String vectorId, int size, long cardinality) {
    }

    record ChangeFile(String path, long size, Map<String, String> partitions) {
    }

    record Result(Verdict verdict, Exception failure) {
        static Result unknown(String message) {
            return new Result(Verdict.UNKNOWN, new IOException(message));
        }
    }

    /** Checked and explicitly non-retryable: Kernel must stop without manufacturing a success result/CRC. */
    static final class Stop extends CommitFailedException {
        Stop(CommitFailedException original, Result result) {
            super(false, false, "Delta commit requires connector outcome recovery", original);
            if (result.failure() != null && result.failure() != original) {
                addSuppressed(result.failure());
            }
        }
    }

    private static final StructType SCHEMA = new StructType()
            .add("add", new StructType().add("path", StringType.STRING)
                    .add("deletionVector", DeltaKernelCompat.deletionVectorSchema())
                    .add("dataChange", BooleanType.BOOLEAN))
            .add("remove", new StructType().add("path", StringType.STRING).add("deletionTimestamp", LongType.LONG)
                    .add("deletionVector", DeltaKernelCompat.deletionVectorSchema())
                    .add("dataChange", BooleanType.BOOLEAN))
            .add("commitInfo", new StructType().add("txnId", StringType.STRING))
            .add("metaData", new StructType().add("id", StringType.STRING)
                    .add("schemaString", StringType.STRING)
                    .add("configuration", new MapType(StringType.STRING, StringType.STRING, true)))
            .add("cdc", new StructType().add("path", StringType.STRING).add("size", LongType.LONG)
                    .add("partitionValues", new MapType(StringType.STRING, StringType.STRING, true))
                    .add("dataChange", BooleanType.BOOLEAN));
    private final Source source;
    private final Probe probe;

    DeltaLakeCommitReceipt(Source source, Probe probe) {
        this.source = source;
        this.probe = probe;
    }

    Result verify(Engine engine, long version, String txnId, String expectedTableId) {
        if (txnId == null || txnId.isBlank() || expectedTableId == null || expectedTableId.isBlank()) {
            return Result.unknown("Missing expected Delta transaction or table identity");
        }
        try {
            Located located = source.locate(engine, version);
            Set<String> outputPaths = probe.outputPaths().get();
            Set<LogicalFile> pending = probe.rowChanges() == null ? Set.of() : probe.rowChanges().expectedRemovals();
            Set<LogicalFile> additions = probe.rowChanges() == null ? Set.of() : probe.rowChanges().expectedAdditions();
            Set<ChangeFile> changes = probe.rowChanges() == null ? Set.of() : probe.rowChanges().expectedChanges();
            var evolution = probe.rowChanges() == null ? null : probe.rowChanges().evolution;
            boolean schemaMatched = evolution == null;
            boolean unexpected = false;
            String loggedTxnId = null;
            String metadataId = null;
            int commitInfos = 0;
            int metadataRows = 0;
            boolean nonempty = false;
            boolean addMatched = false;
            boolean outputMatched = false;
            boolean removeMatched = false;
            boolean malformed = false;
            try (var batches = engine.getJsonHandler().readJsonFiles(
                    DeltaKernelCompat.singleLogFile(located.file()),
                    SCHEMA, Optional.empty())) {
                while (batches.hasNext()) {
                    try (var rows = batches.next().getRows()) {
                        while (rows.hasNext()) {
                            Row row = rows.next();
                            nonempty = true;
                            if (!row.isNullAt(2)) {
                                commitInfos++;
                                Row info = row.getStruct(2);
                                if (!info.isNullAt(0)) {
                                    loggedTxnId = info.getString(0);
                                }
                            }
                            if (!row.isNullAt(3)) {
                                metadataRows++;
                                Row metadata = row.getStruct(3);
                                if (!metadata.isNullAt(0)) {
                                    metadataId = metadata.getString(0);
                                }
                                if (evolution != null && !metadata.isNullAt(1) && !metadata.isNullAt(2)) {
                                    schemaMatched = evolution.matchesMetadata(metadata.getString(1),
                                            DeltaKernelCompat.stringMap(metadata.getMap(2)));
                                }
                            }
                            if (probe.rowChanges() != null && !row.isNullAt(4)) {
                                Row cdc = row.getStruct(4);
                                if (cdc.isNullAt(0)) {
                                    malformed = true;
                                } else {
                                    outputMatched |= probe.rowChanges().referencesOutput(cdc);
                                    unexpected |= cdc.isNullAt(1) || cdc.isNullAt(2) || cdc.isNullAt(3)
                                            || cdc.getBoolean(3) || !changes.remove(new ChangeFile(
                                                    cdc.getString(0), cdc.getLong(1),
                                                    DeltaKernelCompat.stringMap(cdc.getMap(2))));
                                }
                            }
                            if (!row.isNullAt(0)) {
                                Row add = row.getStruct(0);
                                if (add.isNullAt(0)) {
                                    malformed = true;
                                } else if (probe.rowChanges() != null) {
                                    unexpected |= add.isNullAt(2) || !add.getBoolean(2)
                                            || !additions.remove(DeltaKernelCompat.logicalFile(add));
                                    outputMatched |= probe.rowChanges().referencesOutput(add);
                                } else {
                                    addMatched |= add.getString(0).equals(probe.addPath());
                                    outputMatched |= outputPaths.contains(add.getString(0));
                                }
                            }
                            if (!row.isNullAt(1)) {
                                Row remove = row.getStruct(1);
                                if (remove.isNullAt(0)) {
                                    malformed = true;
                                } else {
                                    boolean sameTime = !remove.isNullAt(1)
                                            && remove.getLong(1) == probe.deletionTimestamp();
                                    if (probe.rowChanges() != null) {
                                        boolean match = sameTime && !remove.isNullAt(3) && remove.getBoolean(3)
                                                && pending.remove(DeltaKernelCompat.logicalFile(remove));
                                        outputMatched |= probe.rowChanges().referencesOutput(remove);
                                        removeMatched |= match;
                                        unexpected |= !match;
                                    } else {
                                        removeMatched |= sameTime && remove.getString(0).equals(probe.removePath());
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if (malformed || !nonempty || probe.create() && metadataRows != 1
                    || commitInfos > 1 || metadataRows > 1
                    || metadataRows == 1 && !located.tableId().equals(metadataId)) {
                return Result.unknown("Missing or contradictory Delta commit identity");
            }
            if (!probe.create() && !expectedTableId.equals(located.tableId())) {
                return Result.unknown("Delta table identity changed while determining commit ownership");
            }
            if (loggedTxnId == null || loggedTxnId.isBlank()) {
                // Kernel 4.4.1 and our committers always write an ID. External writers may omit it.
                // Never claim OWN without it; keep operation overlap conservative under this narrow projection.
                boolean metadataAlter = !probe.create() && probe.addPath() == null && probe.removePath() == null;
                if (outputMatched || removeMatched || probe.create() && expectedTableId.equals(metadataId)
                        || metadataAlter && metadataRows == 1) {
                    return Result.unknown("Delta commit without transaction identity may match our operation");
                }
                return new Result(Verdict.OTHER, null);
            }
            if (txnId.equals(loggedTxnId)) {
                if (!expectedTableId.equals(located.tableId()) || probe.create() && !expectedTableId.equals(metadataId)
                        || probe.addPath() != null && !addMatched || probe.removePath() != null && !removeMatched
                        || !schemaMatched || unexpected || !pending.isEmpty() || !additions.isEmpty()
                        || !changes.isEmpty()) {
                    return Result.unknown("Delta transaction identity matched but its content did not");
                }
                return new Result(Verdict.OWN, null);
            }
            if (outputMatched) {
                return Result.unknown("Another Delta transaction references our output path");
            }
            return new Result(Verdict.OTHER, null);
        } catch (IOException | RuntimeException failure) {
            return new Result(Verdict.UNKNOWN, failure);
        }
    }

    /** DDL has no data fragments and no internal retry. Preserve receipt state even if reporting masks Stop. */
    static final class Guard implements Committer {
        private final DeltaLakeCommitReceipt receipt;
        private Committer delegate;
        long confirmedWinner = -1;
        Exception unknown;
        boolean other;
        CommitFailedException otherFailure;

        Guard(Source source, boolean create) {
            receipt = new DeltaLakeCommitReceipt(source, Probe.metadata(create));
        }

        Committer wrap(Committer original) {
            delegate = original;
            if (original instanceof CatalogCommitter catalog) {
                return new CatalogCommitter() {
                    @Override
                    public Map<String, String> getRequiredTableProperties() {
                        return catalog.getRequiredTableProperties();
                    }

                    @Override
                    public CommitResponse commit(Engine engine, CloseableIterator<Row> actions, CommitMetadata metadata)
                            throws CommitFailedException {
                        return Guard.this.commit(engine, actions, metadata);
                    }

                    @Override
                    public void publish(Engine engine, PublishMetadata metadata) throws PublishFailedException {
                        catalog.publish(engine, metadata);
                    }
                };
            }
            return this;
        }

        @Override
        public CommitResponse commit(Engine engine, CloseableIterator<Row> actions, CommitMetadata metadata)
                throws CommitFailedException {
            try {
                CommitResponse response = delegate.commit(engine, actions, metadata);
                confirmedWinner = metadata.getVersion();
                return response;
            } catch (CommitFailedException failure) {
                Result result = receipt.verify(engine, metadata.getVersion(), DeltaKernelCompat.transactionId(metadata),
                        DeltaKernelCompat.effectiveTableId(metadata));
                if (result.verdict() == Verdict.OWN) {
                    confirmedWinner = metadata.getVersion();
                    throw new Stop(failure, result);
                }
                if (result.verdict() == Verdict.UNKNOWN) {
                    Stop stop = new Stop(failure, result);
                    unknown = stop;
                    throw stop;
                }
                other = failure.isConflict();
                otherFailure = failure;
                throw failure;
            }
        }
    }
}
