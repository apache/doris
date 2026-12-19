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

package org.apache.doris.connector.hms;

import org.apache.doris.connector.spi.scan.ConnectorScanContext;

import java.io.Closeable;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * Clean interface for Hive MetaStore client operations.
 *
 * <p>This is the SPI-clean equivalent of fe-core's {@code HMSCachedClient}.
 * All return types use connector-SPI or JDK types — no fe-core dependency.
 * Connector plugins depend on this interface; the implementation
 * ({@link ThriftHmsClient}) handles Thrift pooling and auth.</p>
 *
 * <p>Methods are organized by lifecycle phase:</p>
 * <ul>
 *   <li>Phase 1: Read-only metadata (list, get, exists)</li>
 *   <li>Phase 2: Partition operations</li>
 *   <li>Phase 3: DDL / write operations</li>
 *   <li>Phase 4: ACID transactions</li>
 * </ul>
 */
public interface HmsClient extends Closeable {

    // ========== Phase 1: Read-only metadata ==========

    /**
     * List all database names in the metastore.
     *
     * @return list of database names
     * @throws HmsClientException if the operation fails
     */
    List<String> listDatabases();

    /**
     * Get database metadata.
     *
     * @param dbName database name
     * @return database info
     * @throws HmsClientException if the database is not found or operation fails
     */
    HmsDatabaseInfo getDatabase(String dbName);

    /**
     * List all table names in a database.
     *
     * @param dbName database name
     * @return list of table names
     * @throws HmsClientException if the operation fails
     */
    List<String> listTables(String dbName);

    /**
     * Check whether a table exists.
     *
     * @param dbName    database name
     * @param tableName table name
     * @return true if the table exists
     * @throws HmsClientException if the operation fails
     */
    boolean tableExists(String dbName, String tableName);

    /**
     * Get full table metadata including columns, partition keys,
     * storage descriptor, and parameters.
     *
     * @param dbName    database name
     * @param tableName table name
     * @return table info with SPI-typed columns
     * @throws HmsClientException if the operation fails; confirmed table absence retains a
     *         {@link org.apache.doris.connector.spi.ConnectorTableNotFoundException} cause
     */
    HmsTableInfo getTable(String dbName, String tableName);

    /**
     * Get table metadata bypassing any connector-side table cache — always a fresh metastore read. Used by
     * SHOW CREATE TABLE, which must reflect the latest remote schema even while {@code DESC} (served from the
     * schema cache) still shows a stale one (the {@code use_meta_cache} freshness contract).
     *
     * <p>Default = the cached path: a non-decorating client (e.g. the raw {@link ThriftHmsClient}) has no cache
     * to bypass, so the two are identical for it. <b>Any caching {@code HmsClient} decorator MUST override this</b>
     * to reach its delegate directly, or SHOW CREATE regresses to serving a stale cached table (mirrors
     * {@link #listPartitionNamesFresh}).</p>
     *
     * @param dbName    database name
     * @param tableName table name
     * @return table info with SPI-typed columns, read fresh from the metastore
     * @throws HmsClientException if the operation fails; confirmed table absence retains a
     *         {@link org.apache.doris.connector.spi.ConnectorTableNotFoundException} cause
     */
    default HmsTableInfo getTableFresh(String dbName, String tableName) {
        return getTable(dbName, tableName);
    }

    /**
     * Get default column values for a table.
     *
     * @param dbName    database name
     * @param tableName table name
     * @return map of column name to default value string
     * @throws HmsClientException if the operation fails
     */
    Map<String, String> getDefaultColumnValues(String dbName, String tableName);

    // ========== Phase 2: Partition operations ==========

    /**
     * List partition names for a table.
     *
     * @param dbName    database name
     * @param tableName table name
     * @param maxParts  maximum number of partitions to return
     * @return list of partition name strings (e.g. "dt=2024-01-01/region=us")
     * @throws HmsClientException if the operation fails
     */
    List<String> listPartitionNames(String dbName, String tableName,
            int maxParts);

    default List<String> listPartitionNames(String dbName, String tableName, int maxParts,
            ConnectorScanContext scanContext) {
        scanContext.checkCancelled();
        List<String> names = listPartitionNames(dbName, tableName, maxParts);
        scanContext.checkCancelled();
        return names;
    }

    /**
     * Lists partition names bypassing any decorator cache (a FRESH metastore listing). SHOW PARTITIONS and the
     * {@code partitions} metadata TVF need a fresh view (legacy read the raw pooled client, never the metadata
     * cache); the query-pruning path keeps {@link #listPartitionNames} (cached under {@code use_meta_cache}).
     *
     * <p>Default = the cached path: a non-decorating client (e.g. the raw {@link ThriftHmsClient}) has no cache
     * to bypass, so the two are identical for it. <b>Any caching {@code HmsClient} decorator MUST override this</b>
     * to reach its delegate directly, or SHOW PARTITIONS regresses to serving a stale cached list.
     *
     * @param dbName    database name
     * @param tableName table name
     * @param maxParts  maximum number of partitions to return
     * @return list of partition name strings (e.g. "dt=2024-01-01/region=us")
     * @throws HmsClientException if the operation fails
     */
    default List<String> listPartitionNamesFresh(String dbName, String tableName, int maxParts) {
        return listPartitionNames(dbName, tableName, maxParts);
    }

    /**
     * Lists partitions matching an HMS filter expression.
     *
     * <p>This optional operation is used by selective scan planning to avoid enumerating every partition name
     * before FE-side pruning. Implementations that do not support the metastore filter dialect keep the default
     * and callers fall back to {@link #listPartitionNames(String, String, int)}.</p>
     *
     * @param dbName database name
     * @param tableName table name
     * @param filter HMS {@code get_partitions_by_filter} expression
     * @return matching partition metadata
     */
    default List<HmsPartitionInfo> listPartitionsByFilter(String dbName, String tableName, String filter) {
        throw new UnsupportedOperationException("listPartitionsByFilter is not supported by this client");
    }

    /**
     * Get partition metadata by partition names.
     *
     * @param dbName    database name
     * @param tableName table name
     * @param partNames partition name strings
     * @return exactly one partition per requested name, in request order
     * @throws HmsClientException if the operation fails
     */
    List<HmsPartitionInfo> getPartitions(String dbName, String tableName,
            List<String> partNames);

    /**
     * Returns the requested partitions that still exist, in request order. Missing partitions are omitted;
     * duplicate, unexpected and malformed remote results remain errors. This is used when partition identities
     * came from an earlier listing or snapshot and may disappear before their objects are loaded.
     */
    default List<HmsPartitionInfo> getExistingPartitions(String dbName, String tableName,
            List<String> partNames) {
        return getPartitions(dbName, tableName, partNames);
    }

    /**
     * Returns partition objects together with transport-invocation batching statistics. Implementations that do not
     * expose transport details retain the regular result and report a logical-only event.
     */
    default HmsPartitionBatchResult getPartitionsWithStats(String dbName, String tableName,
            List<String> partNames) {
        long startNanos = System.nanoTime();
        List<HmsPartitionInfo> partitions = getPartitions(dbName, tableName, partNames);
        HmsPartitionBatchStats stats = HmsPartitionBatchStats.builder()
                .requestedItems(partNames.size())
                .logicalElapsedNanos(System.nanoTime() - startNanos)
                .build();
        return new HmsPartitionBatchResult(partitions, stats);
    }

    /**
     * Returns all requested objects, in request order, only if they are already cached. Never performs remote
     * I/O or waits for an in-flight load. An empty Optional means at least one object is unavailable locally,
     * including for clients without a cache. Used to keep warm lookups off the metadata executor.
     */
    default Optional<HmsPartitionBatchResult> getCachedPartitionsWithStats(
            String dbName, String tableName, List<String> partNames) {
        return Optional.empty();
    }

    /**
     * Returns the requested partitions that still exist together with transport-invocation batching statistics.
     * Implementations that do not expose transport details retain the omission-tolerant result and report a
     * logical-only event.
     */
    default HmsPartitionBatchResult getExistingPartitionsWithStats(String dbName, String tableName,
            List<String> partNames) {
        long startNanos = System.nanoTime();
        List<HmsPartitionInfo> partitions = getExistingPartitions(dbName, tableName, partNames);
        HmsPartitionBatchStats stats = HmsPartitionBatchStats.builder()
                .requestedItems(partNames.size())
                .logicalElapsedNanos(System.nanoTime() - startNanos)
                .build();
        return new HmsPartitionBatchResult(partitions, stats);
    }

    /**
     * Request-owned scan lookup. Implementations that split a lookup into physical requests check the context
     * before each request. Caching decorators may share completed values, but must isolate cancellable loads
     * from callers with a different context.
     */
    default HmsPartitionBatchResult getExistingPartitionsWithStats(String dbName, String tableName,
            List<String> partNames, ConnectorScanContext scanContext) {
        scanContext.checkCancelled();
        HmsPartitionBatchResult result = getExistingPartitionsWithStats(dbName, tableName, partNames);
        scanContext.checkCancelled();
        return result;
    }

    /**
     * Get a single partition by its values.
     *
     * @param dbName    database name
     * @param tableName table name
     * @param values    partition column values in declaration order
     * @return partition info
     * @throws HmsClientException if the partition is not found or operation fails
     */
    HmsPartitionInfo getPartition(String dbName, String tableName,
            List<String> values);

    /**
     * Returns HMS-recorded (no-scan) column statistics for the named columns, e.g. for the query-planner
     * column-statistics fast path.
     *
     * <p>Optional: defaults to an empty list so read-only test doubles and clients without column-stats
     * support need not implement it (the caller then degrades to "no stats"). The production
     * {@link ThriftHmsClient} overrides it.</p>
     *
     * @param dbName    database name
     * @param tableName table name
     * @param columns   column names to fetch stats for
     * @return one {@link HmsColumnStatistics} per column that HAS stats (may be shorter than {@code columns})
     */
    default List<HmsColumnStatistics> getTableColumnStatistics(String dbName, String tableName,
            List<String> columns) {
        return Collections.emptyList();
    }

    // ========== Phase 3: DDL / write operations ==========
    //
    // Optional operations: default to throwing so read-only implementations (the partition-pruning
    // test fakes, and connectors that never issue DDL) need not implement them. The production
    // {@link ThriftHmsClient} overrides all of them.

    /**
     * Create a database.
     *
     * @param request database create spec
     * @throws HmsClientException if the operation fails
     */
    default void createDatabase(HmsCreateDatabaseRequest request) {
        throw new UnsupportedOperationException("createDatabase is not supported by this client");
    }

    /**
     * Drop a database. Callers must have already handled IF EXISTS / cascade semantics.
     *
     * @param dbName database name
     * @throws HmsClientException if the operation fails
     */
    default void dropDatabase(String dbName) {
        throw new UnsupportedOperationException("dropDatabase is not supported by this client");
    }

    /**
     * Create a table. When any column carries a default value, it is registered as a Hive default
     * constraint (equivalent to legacy {@code createTableWithConstraints}).
     *
     * @param request table create spec
     * @throws HmsClientException if the table already exists or the operation fails
     */
    default void createTable(HmsCreateTableRequest request) {
        throw new UnsupportedOperationException("createTable is not supported by this client");
    }

    /**
     * Drop a table. Callers must have already handled IF EXISTS and transactional-table rejection.
     *
     * @param dbName    database name
     * @param tableName table name
     * @throws HmsClientException if the operation fails
     */
    default void dropTable(String dbName, String tableName) {
        throw new UnsupportedOperationException("dropTable is not supported by this client");
    }

    /**
     * Truncate a table, or the given partitions of it.
     *
     * @param dbName     database name
     * @param tableName  table name
     * @param partitions partition names to truncate; empty/null truncates the whole table
     * @throws HmsClientException if the operation fails
     */
    default void truncateTable(String dbName, String tableName, List<String> partitions) {
        throw new UnsupportedOperationException("truncateTable is not supported by this client");
    }

    /**
     * Add partitions to a table, stamping each partition's basic statistics onto its parameters.
     * Ports the legacy {@code HMSTransaction} add-partition commit; the implementation batches large
     * lists internally.
     *
     * @param dbName     database name
     * @param tableName  table name
     * @param partitions partitions to create, each with its data-layout and statistics
     * @throws HmsClientException if the operation fails
     */
    default void addPartitions(String dbName, String tableName,
            List<HmsPartitionWithStatistics> partitions) {
        addPartitions(dbName, tableName, partitions, new AddPartitionsProgress());
    }

    /**
     * Track the two prefixes of the input list as each RPC starts and returns. If a call fails,
     * only the submitted but unconfirmed range has an unknown outcome. Use one tracker per call.
     */
    final class AddPartitionsProgress {
        private int submittedCount;
        private int confirmedCount;

        public void batchStarted(int size) {
            submittedCount += size;
        }

        public void batchSucceeded() {
            confirmedCount = submittedCount;
        }

        public int getSubmittedCount() {
            return submittedCount;
        }

        public int getConfirmedCount() {
            return confirmedCount;
        }
    }

    /** Reports progress in input order, including when the method exits exceptionally. */
    default void addPartitions(String dbName, String tableName,
            List<HmsPartitionWithStatistics> partitions, AddPartitionsProgress progress) {
        throw new UnsupportedOperationException("addPartitions is not supported by this client");
    }

    /**
     * Read-modify-write a table's basic statistics parameters (numRows / totalSize / numFiles).
     *
     * @param dbName    database name
     * @param tableName table name
     * @param update    receives the table's current statistics and returns the new statistics
     * @throws HmsClientException if the operation fails
     */
    default void updateTableStatistics(String dbName, String tableName,
            Function<HmsPartitionStatistics, HmsPartitionStatistics> update) {
        throw new UnsupportedOperationException(
                "updateTableStatistics is not supported by this client");
    }

    /**
     * Read-modify-write a single partition's basic statistics parameters.
     *
     * @param dbName        database name
     * @param tableName     table name
     * @param partitionName partition name (e.g. "dt=2024-01-01")
     * @param update        receives the partition's current statistics and returns the new statistics
     * @throws HmsClientException if the operation fails
     */
    default void updatePartitionStatistics(String dbName, String tableName, String partitionName,
            Function<HmsPartitionStatistics, HmsPartitionStatistics> update) {
        throw new UnsupportedOperationException(
                "updatePartitionStatistics is not supported by this client");
    }

    /**
     * Drop a partition by its values.
     *
     * @param dbName          database name
     * @param tableName       table name
     * @param partitionValues partition column values in declaration order
     * @param deleteData      whether to also delete the partition's data files
     * @return true if a partition was dropped
     * @throws HmsClientException if the operation fails
     */
    default boolean dropPartition(String dbName, String tableName,
            List<String> partitionValues, boolean deleteData) {
        throw new UnsupportedOperationException("dropPartition is not supported by this client");
    }

    /**
     * Not-found-tolerant probe for whether a partition exists (used to downgrade a NEW-partition
     * write to an APPEND when the Doris cache missed a partition that already exists in HMS).
     *
     * @param dbName          database name
     * @param tableName       table name
     * @param partitionValues partition column values in declaration order
     * @return true if the partition exists in the metastore
     * @throws HmsClientException if the operation fails for a reason other than not-found
     */
    default boolean partitionExists(String dbName, String tableName,
            List<String> partitionValues) {
        throw new UnsupportedOperationException("partitionExists is not supported by this client");
    }

    /**
     * Acquire a standalone exclusive lock over a non-transactional Hive table.
     *
     * @return the HMS lock id, which the caller must release with {@link #releaseLock(long)}
     */
    default long acquireExclusiveTableLock(String queryId, String user, String dbName,
            String tableName, long timeoutMs) {
        throw new UnsupportedOperationException(
                "acquireExclusiveTableLock is not supported by this client");
    }

    /** Release a standalone HMS lock. */
    default void releaseLock(long lockId) {
        throw new UnsupportedOperationException("releaseLock is not supported by this client");
    }

    /** Heartbeat a standalone HMS lock so long-running publication cannot lose its exclusion lease. */
    default void heartbeatLock(long lockId) {
        throw new UnsupportedOperationException("heartbeatLock is not supported by this client");
    }

    // ========== Phase 5: Metastore notification events (incremental metadata sync) ==========
    //
    // Optional: the incremental-metadata event feed. Only the production {@link ThriftHmsClient}
    // (and the {@link CachingHmsClient} pass-through) implement these; read-only test doubles and
    // connectors without an event feed keep the throwing defaults.

    /**
     * The metastore's current (latest) notification event id, or {@code -1} if unavailable. Used to
     * cheaply decide whether there is anything new to pull.
     *
     * @throws HmsClientException if the operation fails
     */
    default long getCurrentNotificationEventId() {
        throw new UnsupportedOperationException(
                "getCurrentNotificationEventId is not supported by this client");
    }

    /**
     * Fetch the next batch of notification events after {@code lastEventId} (exclusive), up to
     * {@code maxEvents}, as SPI-clean DTOs.
     *
     * @param lastEventId the last event id already consumed
     * @param maxEvents   maximum number of events to return
     * @return the events in ascending id order (empty when none)
     * @throws HmsClientException if the operation fails; when the metastore has trimmed its
     *         notification log past {@code lastEventId} the message carries the
     *         {@code REPL_EVENTS_MISSING_IN_METASTORE} sentinel so the caller can fall back to a
     *         full refresh
     */
    default List<HmsNotificationEvent> getNextNotification(long lastEventId, int maxEvents) {
        throw new UnsupportedOperationException("getNextNotification is not supported by this client");
    }
}
