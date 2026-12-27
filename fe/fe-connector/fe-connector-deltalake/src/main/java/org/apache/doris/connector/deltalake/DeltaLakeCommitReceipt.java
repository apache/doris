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
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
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
            Supplier<Set<String>> outputPaths, DeltaKernelCompat.RowChanges rowChanges,
            DeltaKernelCompat.OptimizeFiles optimizeFiles) {
        Probe(String addPath, String removePath, long deletionTimestamp, boolean create,
                Supplier<Set<String>> outputPaths, DeltaKernelCompat.RowChanges rowChanges) {
            this(addPath, removePath, deletionTimestamp, create, outputPaths, rowChanges, null);
        }

        Probe(String addPath, String removePath, long deletionTimestamp, boolean create,
                Supplier<Set<String>> outputPaths) {
            this(addPath, removePath, deletionTimestamp, create, outputPaths, null, null);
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
            .add("metaData", new StructType().add("id", StringType.STRING))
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
            var optimize = probe.optimizeFiles();
            boolean exactFiles = probe.rowChanges() != null || optimize != null;
            boolean expectedDataChange = optimize == null;
            Set<LogicalFile> pending = probe.rowChanges() != null
                    ? probe.rowChanges().expectedRemovals()
                    : optimize != null ? optimize.expectedRemovals() : Set.of();
            Set<LogicalFile> additions = probe.rowChanges() != null
                    ? probe.rowChanges().expectedAdditions()
                    : optimize != null ? optimize.expectedAdditions() : Set.of();
            Set<ChangeFile> changes = probe.rowChanges() == null ? Set.of() : probe.rowChanges().expectedChanges();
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
                                if (optimize != null) {
                                    unexpected = true;
                                }
                                Row metadata = row.getStruct(3);
                                if (!metadata.isNullAt(0)) {
                                    metadataId = metadata.getString(0);
                                }
                            }
                            if (exactFiles && !row.isNullAt(4)) {
                                if (optimize != null) {
                                    unexpected = true;
                                } else {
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
                            }
                            if (!row.isNullAt(0)) {
                                Row add = row.getStruct(0);
                                if (add.isNullAt(0)) {
                                    malformed = true;
                                } else if (exactFiles) {
                                    unexpected |= add.isNullAt(2) || add.getBoolean(2) != expectedDataChange
                                            || !additions.remove(DeltaKernelCompat.logicalFile(add));
                                    outputMatched |= optimize != null
                                            ? optimize.referencesOutput(add)
                                            : probe.rowChanges().referencesOutput(add);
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
                                    if (exactFiles) {
                                        boolean match = sameTime && !remove.isNullAt(3)
                                                && remove.getBoolean(3) == expectedDataChange
                                                && pending.remove(DeltaKernelCompat.logicalFile(remove));
                                        outputMatched |= optimize != null
                                                ? optimize.referencesOutput(remove)
                                                : probe.rowChanges().referencesOutput(remove);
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
                        || unexpected || !pending.isEmpty() || !additions.isEmpty()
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

    // Built only on acknowledgement loss, after Kernel has calculated ICT and the new row ID watermark.
    record RestoreProbe(DeltaLakeRestorePlan plan, CommitMetadata commit) {
        Result verify(Source source, Engine engine) {
            try {
                Located located = source.locate(engine, commit.getVersion());
                String expected = DeltaKernelCompat.transactionId(commit);
                if (expected == null || expected.isBlank()
                        || !DeltaKernelCompat.tableId(plan.latest).equals(located.tableId())) {
                    return Result.unknown("Missing transaction ID or replaced Delta RESTORE table");
                }
                Set<LogicalFile> adds = new HashSet<>();
                Set<LogicalFile> removes = new HashSet<>();
                plan.additions().forEach(row -> adds.add(DeltaKernelCompat.logicalFile(row)));
                plan.removals.actions.forEach(row -> removes.add(DeltaKernelCompat.restoreRemoval(row)));
                Set<String> domains = new HashSet<>();
                String id = null;
                boolean metadata = false;
                boolean protocol = false;
                boolean mismatch = false;
                try (var batches = engine.getJsonHandler().readJsonFiles(
                        DeltaKernelCompat.singleLogFile(located.file()), DeltaKernelCompat.RESTORE_RECEIPT,
                        Optional.empty())) {
                    while (batches.hasNext()) {
                        try (var rows = batches.next().getRows()) {
                            while (rows.hasNext()) {
                                Row row = rows.next();
                                if (!row.isNullAt(0)) {
                                    Row add = row.getStruct(0);
                                    mismatch |= add.isNullAt(2) || !add.getBoolean(2)
                                            || !adds.remove(DeltaKernelCompat.logicalFile(add));
                                }
                                if (!row.isNullAt(1)) {
                                    Row remove = row.getStruct(1);
                                    mismatch |= remove.isNullAt(1) || remove.getLong(1) != plan.removals.timestamp
                                            || remove.isNullAt(3) || !remove.getBoolean(3)
                                            || !removes.remove(DeltaKernelCompat.logicalFile(remove));
                                }
                                if (!row.isNullAt(2)) {
                                    Row info = row.getStruct(2);
                                    if (id != null || info.isNullAt(0)) {
                                        return Result.unknown("Ambiguous Delta RESTORE commit identity");
                                    }
                                    id = info.getString(0);
                                    mismatch |= info.isNullAt(1) || !"RESTORE".equals(info.getString(1));
                                }
                                if (!row.isNullAt(3)) {
                                    mismatch |= metadata || !DeltaKernelCompat.matchesRestoreMetadata(
                                            commit, row.getStruct(3));
                                    metadata = true;
                                }
                                if (!row.isNullAt(4)) {
                                    mismatch |= protocol || !DeltaKernelCompat.matchesRestoreProtocol(
                                            commit, row.getStruct(4));
                                    protocol = true;
                                }
                                if (!row.isNullAt(5)) {
                                    mismatch |= !DeltaKernelCompat.matchesRestoreDomain(
                                            commit, row.getStruct(5), domains);
                                }
                                mismatch |= !row.isNullAt(6);
                            }
                        }
                    }
                }
                if (id == null || id.isBlank()) {
                    return Result.unknown("Missing Delta RESTORE transaction identity");
                }
                if (!expected.equals(id)) {
                    return new Result(Verdict.OTHER, null);
                }
                if (mismatch || !adds.isEmpty() || !removes.isEmpty()
                        || metadata != commit.getNewMetadataOpt().isPresent()
                        || protocol != commit.getNewProtocolOpt().isPresent()
                        || domains.size() != commit.getCommitDomainMetadatas().size()) {
                    return Result.unknown("Delta RESTORE transaction content did not match");
                }
                return new Result(Verdict.OWN, null);
            } catch (IOException | RuntimeException failure) {
                return new Result(Verdict.UNKNOWN, failure);
            }
        }
    }

    /** Single-attempt commits retain their receipt even if reporting masks Stop. */
    static final class Guard implements Committer {
        private final BiFunction<Engine, CommitMetadata, Result> verify;
        private Committer delegate;
        long confirmedWinner = -1;
        Exception unknown;
        boolean other;
        CommitFailedException otherFailure;

        Guard(Source source, boolean create) {
            var receipt = new DeltaLakeCommitReceipt(source, Probe.metadata(create));
            verify = (engine, metadata) -> receipt.verify(engine, metadata.getVersion(),
                    DeltaKernelCompat.transactionId(metadata), DeltaKernelCompat.effectiveTableId(metadata));
        }

        Guard(Source source, DeltaLakeRestorePlan plan) {
            verify = (engine, metadata) -> new RestoreProbe(plan, metadata).verify(source, engine);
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
                Result result = verify.apply(engine, metadata);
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
