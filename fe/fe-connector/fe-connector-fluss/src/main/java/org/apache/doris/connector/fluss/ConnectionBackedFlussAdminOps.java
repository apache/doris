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

package org.apache.doris.connector.fluss;

import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.fluss.client.Connection;
import org.apache.fluss.client.admin.Admin;
import org.apache.fluss.client.admin.OffsetSpec;
import org.apache.fluss.client.metadata.KvSnapshots;
import org.apache.fluss.client.metadata.LakeSnapshot;
import org.apache.fluss.exception.FlussRuntimeException;
import org.apache.fluss.exception.LeaderNotAvailableException;
import org.apache.fluss.exception.NetworkException;
import org.apache.fluss.exception.NotLeaderOrFollowerException;
import org.apache.fluss.metadata.PartitionInfo;
import org.apache.fluss.metadata.PartitionSpec;
import org.apache.fluss.metadata.TableInfo;
import org.apache.fluss.metadata.TablePath;
import org.apache.fluss.metadata.TableStats;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

/**
 * {@link FlussAdminOps} over a live fluss {@link Connection}: the one place in this connector that
 * deals with futures, timeouts and error wrapping.
 *
 * <p>Each statement borrows the catalog's {@link FlussAdminSession}. The session acquires the shared
 * admin lazily and closes it after catalog retirement and the last borrower's release.
 */
public class ConnectionBackedFlussAdminOps implements FlussAdminOps {

    /**
     * Wait budget for a metadata future. The SDK can block synchronously before returning the first
     * future. Offset retries run on a separate worker to bound that part of each retry too.
     */
    private static final long TIMEOUT_MS = 60_000L;

    private static final int MAX_LEADER_RETRIES = 4;

    private final FlussAdminSession session;
    private final String catalogName;
    private final String bootstrapServers;
    private final FlussTableInfoCache tableInfos;
    private final FlussPartitionListCache partitionLists;

    public ConnectionBackedFlussAdminOps(Connection connection, String catalogName, String bootstrapServers) {
        this(connection, catalogName, bootstrapServers, new FlussTableInfoCache(0));
    }

    ConnectionBackedFlussAdminOps(Connection connection, String catalogName, String bootstrapServers,
            FlussTableInfoCache tableInfos) {
        this(new FlussAdminSession(() -> connection), catalogName, bootstrapServers, tableInfos,
                new FlussPartitionListCache(0));
    }

    ConnectionBackedFlussAdminOps(FlussAdminSession session, String catalogName, String bootstrapServers,
            FlussTableInfoCache tableInfos, FlussPartitionListCache partitionLists) {
        this.session = session;
        this.catalogName = catalogName;
        this.bootstrapServers = bootstrapServers;
        this.tableInfos = tableInfos;
        this.partitionLists = partitionLists;
    }

    @Override
    public List<String> listDatabases() {
        return await(admin -> admin.listDatabases(), "listDatabases");
    }

    @Override
    public boolean databaseExists(String databaseName) {
        return await(admin -> admin.databaseExists(databaseName), "databaseExists(" + databaseName + ")");
    }

    @Override
    public List<String> listTables(String databaseName) {
        return await(admin -> admin.listTables(databaseName), "listTables(" + databaseName + ")");
    }

    @Override
    public boolean tableExists(TablePath tablePath) {
        return await(admin -> admin.tableExists(tablePath), "tableExists(" + tablePath + ")");
    }

    @Override
    public TableInfo getTableInfo(TablePath tablePath) {
        return tableInfos.get(tablePath,
                () -> await(admin -> admin.getTableInfo(tablePath), "getTableInfo(" + tablePath + ")"));
    }

    @Override
    public List<PartitionInfo> listPartitionInfos(TablePath tablePath) {
        return await(admin -> admin.listPartitionInfos(tablePath), "listPartitionInfos(" + tablePath + ")");
    }

    @Override
    public List<PartitionInfo> listPartitionInfosForPruning(TablePath tablePath) {
        return partitionLists.get(tablePath, () -> listPartitionInfos(tablePath));
    }

    @Override
    public List<PartitionInfo> listPartitionInfos(TablePath tablePath, PartitionSpec partialPartitionSpec) {
        return await(admin -> admin.listPartitionInfos(tablePath, partialPartitionSpec),
                "listPartitionInfos(" + tablePath + ", " + partialPartitionSpec + ")");
    }

    @Override
    public TableStats getTableStats(TablePath tablePath) {
        return await(admin -> admin.getTableStats(tablePath), "getTableStats(" + tablePath + ")");
    }

    @Override
    public KvSnapshots getLatestKvSnapshots(TablePath tablePath) {
        return await(admin -> admin.getLatestKvSnapshots(tablePath),
                "getLatestKvSnapshots(" + tablePath + ")");
    }

    @Override
    public KvSnapshots getLatestKvSnapshots(TablePath tablePath, String partitionName) {
        return await(admin -> admin.getLatestKvSnapshots(tablePath, partitionName),
                "getLatestKvSnapshots(" + tablePath + ", " + partitionName + ")");
    }

    @Override
    public LakeSnapshot getReadableLakeSnapshot(TablePath tablePath) {
        return await(admin -> admin.getReadableLakeSnapshot(tablePath),
                "getReadableLakeSnapshot(" + tablePath + ")");
    }

    @Override
    public Map<Integer, Long> listOffsets(TablePath tablePath, long tableId, String partitionName,
            Collection<Integer> buckets, OffsetSpec offsetSpec) {
        String operation = "listOffsets(" + tablePath + ", " + partitionName + ", " + buckets + ")";
        if (partitionName != null) {
            // Fluss 1.0 resolves partition names in a tablet cache and returns only bucket offsets.
            // A retry could succeed against an old partition even after the registry reports the
            // new ID. Propagate leadership failures until the SDK can pin the requested identity.
            return await(admin -> admin.listOffsets(tablePath, partitionName, buckets, offsetSpec).all(), operation);
        }
        // During an election the old leader can disappear before the new route is published.
        // Reissuing listOffsets refreshes Fluss metadata. Retry the whole set, never mix partial replies.
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
        for (int attempt = 0; ; attempt++) {
            try {
                Function<Admin, CompletableFuture<Map<Integer, Long>>> request =
                        admin -> admin.listOffsets(tablePath, buckets, offsetSpec).all();
                if (attempt == 0) {
                    return await(request, operation, deadline);
                }
                // The SDK joins metadata RPCs before returning its future. Include those synchronous
                // calls and the identity check in the original budget, even on a stalled coordinator.
                Future<Map<Integer, Long>> retry = session.retry(() -> {
                    Map<Integer, Long> offsets = await(request, operation, deadline);
                    verifyIdentity(tablePath, tableId, deadline);
                    return offsets;
                });
                return waitFor(retry, operation, deadline);
            } catch (RejectedExecutionException busy) {
                throw new DorisConnectorException(describe(operation, "could not schedule a leader retry"), busy);
            } catch (FlussRuntimeException | CompletionException e) {
                long delayMs = 100L << attempt;
                if (!isRetryableOffsetFailure(e) || attempt >= MAX_LEADER_RETRIES
                        || deadline - System.nanoTime() <= TimeUnit.MILLISECONDS.toNanos(delayMs)) {
                    throw e;
                }
                try {
                    Thread.sleep(delayMs);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new DorisConnectorException(describe(operation, "was interrupted"), interrupted);
                }
                if (deadline - System.nanoTime() <= 0) {
                    throw e;
                }
            }
        }
    }

    private void verifyIdentity(TablePath path, long tableId, long deadline) {
        // Fluss addresses offset requests by name. A replacement may return zero offsets, so no
        // range reaches BE to check its ID. Bypass the table cache before accepting the retry.
        if (await(admin -> admin.getTableInfo(path), "getTableInfo(" + path + ")", deadline)
                .getTableId() != tableId) {
            throw new DorisConnectorException("Fluss table " + path
                    + " changed during offset lookup. Retry the query.");
        }
    }

    private static boolean isRetryableOffsetFailure(RuntimeException failure) {
        // FlussAdmin.listOffsets joins getTableInfo synchronously, wrapping tablet disconnects.
        Throwable error = failure instanceof CompletionException ? failure.getCause() : failure;
        // A stopped tablet may disconnect before it can report the leadership change.
        // Fluss 1.0 MetadataUpdater.leaderFor has no typed exception for an unassigned leader.
        return error instanceof NetworkException || error instanceof LeaderNotAvailableException
                || error instanceof NotLeaderOrFollowerException
                || (error != null && error.getClass() == FlussRuntimeException.class && error.getMessage() != null
                        && error.getMessage().startsWith("Leader not found after retry  "));
    }

    private <T> T await(Function<Admin, CompletableFuture<T>> request, String operation) {
        return await(request, operation, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS));
    }

    private <T> T await(Function<Admin, CompletableFuture<T>> request, String operation, long deadline) {
        return session.call(admin -> waitFor(request.apply(admin), operation, deadline));
    }

    private <T> T waitFor(Future<T> future, String operation, long deadline) {
        try {
            return future.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new DorisConnectorException(describe(operation, "was interrupted"), e);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new DorisConnectorException(describe(operation, "timed out after " + TIMEOUT_MS + " ms"), e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) {
                // Fluss's own errors (ApiException subclasses) are RuntimeExceptions, and callers
                // discriminate on their type — LakeTableSnapshotNotExistException is what tells scan
                // planning that this table has nothing readable in the lake yet. Wrapping them here
                // would turn that decision into string matching, so they travel unchanged.
                throw (RuntimeException) cause;
            }
            throw new DorisConnectorException(describe(operation, "failed"), cause == null ? e : cause);
        }
    }

    private String describe(String operation, String outcome) {
        return "fluss catalog '" + catalogName + "': " + operation + " " + outcome
                + " (" + FlussCatalogProperties.BOOTSTRAP_SERVERS + "=" + bootstrapServers + ")";
    }
}
