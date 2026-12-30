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

package org.apache.doris.nereids.spm.manager;

import org.apache.doris.nereids.spm.BaselinePlan;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.statistics.repository.ResultRow;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * White-box access to {@link BaselineManager} internals for unit tests.
 *
 * The manager ships NO test hooks: every state read / test driver lives here, on the test
 * side, and reaches the production members through reflection. The helpers mirror exactly
 * the behavior of the historic {@code *ForTest} accessors so the tests keep asserting the
 * same state; when a production member is renamed the failure is loud and local.
 */
public final class BaselineManagerTestAccess {

    private static final Class<?> MANAGER = BaselineManager.class;

    private BaselineManagerTestAccess() {
    }

    // ==================== generic reflection ====================

    private static Field field(String name) {
        try {
            Field f = MANAGER.getDeclaredField(name);
            f.setAccessible(true);
            return f;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Object get(BaselineManager manager, String name) {
        try {
            return field(name).get(manager);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void set(BaselineManager manager, String name, Object value) {
        try {
            field(name).set(manager, value);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Object staticValue(String name) {
        try {
            return field(name).get(null);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Method method(Class<?> owner, String name, Class<?>... params) {
        try {
            Method m = owner.getDeclaredMethod(name, params);
            m.setAccessible(true);
            return m;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Object invoke(BaselineManager manager, String name, Class<?>[] params, Object... args) {
        try {
            return method(MANAGER, name, params).invoke(manager, args);
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw rethrow(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Object invokeStatic(String name, Class<?>[] params, Object... args) {
        try {
            return method(MANAGER, name, params).invoke(null, args);
        } catch (java.lang.reflect.InvocationTargetException e) {
            throw rethrow(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static RuntimeException rethrow(Throwable cause) {
        if (cause instanceof RuntimeException) {
            return (RuntimeException) cause;
        }
        if (cause instanceof Error) {
            throw (Error) cause;
        }
        return new IllegalStateException(cause);
    }

    // ==================== store state ====================

    /**
     * Resets the in-memory store to the "test-managed" state (mirror of the historic
     * clearForTest): the published maps / pending registries start empty and the durable
     * table is never touched from a unit test.
     */
    public static void clear(BaselineManager manager) {
        ReentrantReadWriteLock lock = (ReentrantReadWriteLock) get(manager, "stateLock");
        lock.writeLock().lock();
        try {
            set(manager, "loaded", true);
            set(manager, "persistToTable", false);
            ((List<?>) get(manager, "pendingCreates")).clear();
            ((Map<?, ?>) get(manager, "pendingMutationFences")).clear();
            ((Map<?, ?>) staticValue("pendingDroppedMarkers")).clear();
            ((Map<?, ?>) staticValue("pendingDropTombstoneConfirmations")).clear();
            ((Map<?, ?>) staticValue("pendingDropKeyCleanups")).clear();
            ((Map<?, ?>) staticValue("unresolvedMutationWindows")).clear();
            set(manager, "knownHashes", new ConcurrentHashMap<Long, Long>());
            clearRowCache(manager);
            set(manager, "maxPersistedIdSeen", 0L);
            manager.advanceStateVersion();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Evicts a single baseline row through the production drop path (mirror of the
     * cache-eviction call site): the row leaves the cache / masks and the key epoch
     * advances so an in-flight load of the same key cannot republish it.
     */
    public static void removeCachedBaseline(BaselineManager manager, BaselinePlan plan) {
        invoke(manager, "removeCachedBaseline", new Class<?>[] {BaselinePlan.class}, plan);
    }

    /**
     * Turns the manager's DURABLE refresh path ON without loading (round-92): clear() leaves it
     * OFF so a unit test never touches the table, but refreshFromInternalTable returns early
     * unless the durable path is enabled.
     */
    public static void enableDurableRefresh(BaselineManager manager) {
        set(manager, "persistToTable", true);
    }

    /** Publication lock held by a refresh while merging a complete snapshot. */
    public static ReentrantReadWriteLock.WriteLock stateWriteLock(BaselineManager manager) {
        return ((ReentrantReadWriteLock) get(manager, "stateLock")).writeLock();
    }

    /** The monitor that serializes the durable WRITERS (see refreshFromInternalTable). */
    public static Object writerLock(BaselineManager manager) {
        return get(manager, "writerLock");
    }

    /**
     * Advances the store generation WITHOUT unloading (mirror of the forwarded-DDL / invalidation
     * fence): a snapshot whose read started before it must be discarded.
     */
    public static void bumpStoreGeneration(BaselineManager manager) {
        manager.advanceStoreGeneration();
    }

    /** Unloads the published maps without touching the table (mirror of prepareLoadForTest). */
    public static void prepareLoad(BaselineManager manager) {
        ReentrantReadWriteLock lock = (ReentrantReadWriteLock) get(manager, "stateLock");
        lock.writeLock().lock();
        try {
            set(manager, "loaded", false);
            set(manager, "knownHashes", new ConcurrentHashMap<Long, Long>());
            clearRowCache(manager);
            manager.advanceStateVersion();
        } finally {
            lock.writeLock().unlock();
        }
    }

    private static void clearRowCache(BaselineManager manager) {
        invokeOnCache(manager, "clear");
    }

    private static Object invokeOnCache(BaselineManager manager, String name) {
        return invokeOnCache(manager, name, new Class<?>[0]);
    }

    private static Object invokeOnCache(BaselineManager manager, String name,
            Class<?>[] params, Object... args) {
        Object cache = get(manager, "baselineCache");
        try {
            java.lang.reflect.Method m;
            try {
                m = cache.getClass().getDeclaredMethod(name, params);
            } catch (NoSuchMethodException inherited) {
                m = cache.getClass().getMethod(name, params);
            }
            m.setAccessible(true);
            return m.invoke(cache, args);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    public static ReentrantLock cacheLock(BaselineManager manager) {
        Object cache = get(manager, "baselineCache");
        try {
            Field lock = cache.getClass().getDeclaredField("lock");
            lock.setAccessible(true);
            return (ReentrantLock) lock.get(cache);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    public static int cachedHashCount(BaselineManager manager) {
        Object cache = get(manager, "baselineCache");
        ReentrantLock lock = cacheLock(manager);
        lock.lock();
        try {
            Field entries = cache.getClass().getDeclaredField("entries");
            entries.setAccessible(true);
            return ((Map<?, ?>) entries.get(cache)).size();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * The number of rows the cache serves for one hash WITHOUT a read: 0 proves the hash
     * was evicted (or its publication was discarded), a positive count proves the
     * reconciled set was cached (round-63: the miss-path regression tests).
     */
    public static int cachedHashCountFor(BaselineManager manager, long hash) {
        Object rows = invokeOnCache(manager, "getComplete",
                new Class<?>[] {long.class}, hash);
        return rows == null ? 0 : ((List<?>) rows).size();
    }

    /** The cached row of one id (null proves the row-cache entry is absent). */
    public static BaselinePlan rawCacheGet(BaselineManager manager, long id) {
        return (BaselinePlan) invokeOnCache(manager, "getById",
                new Class<?>[] {long.class}, id);
    }

    /**
     * Installs one row as a COMPLETE by-hash cache entry (the state a warm match leaves
     * behind), so a test can drive the CACHED branch of a code path deterministically
     * without depending on what a refresh happens to warm.
     *
     * @param manager the manager under test
     * @param plan    the row to install
     */
    public static void installCachedRow(BaselineManager manager, BaselinePlan plan) {
        invokeOnCache(manager, "putCompleteLocked",
                new Class<?>[] {long.class, List.class},
                plan.getBindSqlHash(), java.util.List.of(plan));
    }

    /**
     * Removes ONLY the row-cache entry of one id (no epoch change, no durable effect):
     * forces the DROP path under test to run its CACHE-MISS branch deterministically.
     */
    public static void evictRowFromCacheOnly(BaselineManager manager, long id) {
        invokeOnCache(manager, "removeRow", new Class<?>[] {long.class}, id);
    }

    /**
     * The hashes with a matching-path cache-miss load in flight (round-64 miss
     * coalescing): 0 proves the marker of a finished read was released.
     */
    public static int inflightMissLoadCount(BaselineManager manager) {
        return ((Map<?, ?>) get(manager, "inflightHashLoads")).size();
    }

    public static int pendingCreateCount(BaselineManager manager) {
        return ((List<?>) get(manager, "pendingCreates")).size();
    }

    /** Age existing pending-create records without changing the production fence or waiting 30 minutes. */
    @SuppressWarnings("unchecked")
    public static void expirePendingCreates(BaselineManager manager) {
        synchronized (writerLock(manager)) {
            List<Object> pendingCreates = (List<Object>) get(manager, "pendingCreates");
            long expiredSince = System.currentTimeMillis()
                    - ((Number) staticValue("PENDING_CREATE_FENCE_MILLIS")).longValue() - 1000L;
            for (int i = 0; i < pendingCreates.size(); i++) {
                Object pending = pendingCreates.get(i);
                try {
                    Field plan = pending.getClass().getDeclaredField("plan");
                    plan.setAccessible(true);
                    java.lang.reflect.Constructor<?> constructor =
                            pending.getClass().getDeclaredConstructor(BaselinePlan.class, long.class);
                    constructor.setAccessible(true);
                    pendingCreates.set(i, constructor.newInstance(plan.get(pending), expiredSince));
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException(e);
                }
            }
        }
    }

    /** Age only the unconfirmed retry, leaving the confirmed lower bound intact. */
    public static void expirePendingMutationFence(BaselineManager manager, long id) {
        synchronized (writerLock(manager)) {
            Object fence = ((Map<?, ?>) get(manager, "pendingMutationFences")).get(id);
            try {
                Field since = fence.getClass().getDeclaredField("sinceMillis");
                since.setAccessible(true);
                since.setLong(fence, System.currentTimeMillis()
                        - ((Number) staticValue("PENDING_MUTATION_FENCE_MILLIS")).longValue() - 1000L);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    public static boolean hasPendingMutationFence(BaselineManager manager, long id) {
        return ((Map<?, ?>) get(manager, "pendingMutationFences")).containsKey(id);
    }

    public static boolean isPendingMutationFenceConfirmed(BaselineManager manager, long id) {
        Object fence = ((Map<?, ?>) get(manager, "pendingMutationFences")).get(id);
        if (fence == null) {
            return false;
        }
        try {
            Field confirmed = fence.getClass().getDeclaredField("confirmed");
            confirmed.setAccessible(true);
            return (Boolean) confirmed.get(fence);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    public static boolean owesDropTombstoneConfirmation(long id) {
        return ((Map<?, ?>) staticValue("pendingDropTombstoneConfirmations")).containsKey(id);
    }

    public static boolean holdsUnresolvedMutationWindow() {
        return !((Map<?, ?>) staticValue("unresolvedMutationWindows")).isEmpty();
    }

    /**
     * Opens one shared mutation window through the PRODUCTION path (round-73 #6: the tick's
     * cluster-wide uniqueness is verified here).
     */
    public static long beginRowMutation(BaselineManager manager) {
        return ((Number) invoke(manager, "beginRowMutation", new Class<?>[0])).longValue();
    }

    /** Closes one shared mutation window through the production path. */
    public static void endRowMutation(BaselineManager manager, long tick) {
        invoke(manager, "endRowMutation", new Class<?>[] {long.class}, tick);
    }

    /**
     * Runs the snapshot's drop-tombstone filter (round-73 #4: the identity-state reads it
     * issues) and returns the surviving row count.
     */
    public static int filterSnapshot(BaselineManager manager, Map<Long, BaselinePlan> snapshot) {
        Map<?, ?> filtered = (Map<?, ?>) invoke(manager, "filterResurrectedRows",
                new Class<?>[] {Map.class}, snapshot);
        return filtered.size();
    }

    /** The identity of a DROP whose KEY CLEANUP is still retained (see round-73 #2). */
    public static boolean retainsDropKeyCleanup(long id) {
        return ((Map<?, ?>) staticValue("pendingDropKeyCleanups")).containsKey(id);
    }

    /**
     * The published epoch of one hash in the match index (see round-78: the refresh advances it
     * from ONE changed-hash set derived from the durable content signature).
     *
     * @param manager the manager
     * @param hash    the bindSqlHash
     * @return the current epoch, or -1 when the hash is not published
     */
    public static long knownHashEpoch(BaselineManager manager, long hash) {
        Object epoch = ((Map<?, ?>) get(manager, "knownHashes")).get(hash);
        return epoch == null ? -1L : ((Number) epoch).longValue();
    }

    /**
     * Runs the create's ownership proof (round-74: the store-assembled reservation view).
     *
     * @param manager       the manager
     * @param id            the id the CREATE reserved
     * @param bindSqlDigest the identity's canonical bind digest
     * @param planSqlHash   the identity's plan SQL hash
     */
    public static void confirmReservationReadable(BaselineManager manager, long id,
            String bindSqlDigest, long planSqlHash) {
        invoke(manager, "confirmReservationReadable",
                new Class<?>[] {long.class, String.class, long.class},
                id, bindSqlDigest, planSqlHash);
    }

    /**
     * The count statements the prune visibility proof runs for one schema fingerprint
     * shape (see the round-72 fix): an EMPTY fingerprint stores two shapes, so the proof
     * must cover both.
     */
    @SuppressWarnings("unchecked")
    public static java.util.List<String> countVersionsBeforeSqlTexts(String schemaFingerprint) {
        return (java.util.List<String>) invokeStatic("countVersionsBeforeSqlTexts",
                new Class<?>[] {String.class}, schemaFingerprint);
    }

    /**
     * The newest stored instant of one id, read under a QUIET shared mutation clock (see
     * BaselineManager#readNewestStoredUpdateMicrosAroundQuietClock): the REAL flip's REPAIR path
     * orders its row against THIS value, so it must fail retryably while any window is open.
     */
    public static long newestStoredInstantAroundQuietClock(BaselineManager manager, long id) {
        return (Long) invoke(manager, "readNewestStoredUpdateMicrosAroundQuietClock",
                new Class<?>[] {long.class}, id);
    }

    /**
     * The stored instant (epoch microseconds) the single HELD mutation window expects: a
     * snapshot row only proves the outcome when it carries this instant or a LATER one (a
     * same-status row the intent supersedes is NOT the outcome, see round-71 #10a).
     */
    public static long heldMutationWindowAttemptedUpdateTime() {
        Map<?, ?> windows = (Map<?, ?>) staticValue("unresolvedMutationWindows");
        if (windows.isEmpty()) {
            throw new IllegalStateException("no held mutation window");
        }
        Object window = windows.values().iterator().next();
        try {
            Field attempted = window.getClass().getDeclaredField("attemptedUpdateTimeMicros");
            attempted.setAccessible(true);
            return (Long) attempted.get(window);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /** Records one mutation fence (round-63: the by-hash miss reconciliation). */
    public static void recordPendingMutationFence(BaselineManager manager, long id,
            org.apache.doris.nereids.spm.BaselineStatus status, long updateTimeMicros) {
        invoke(manager, "recordPendingMutationFence",
                new Class<?>[] {long.class, org.apache.doris.nereids.spm.BaselineStatus.class,
                        long.class},
                id, status, updateTimeMicros);
    }

    public static void removePendingMutationFence(BaselineManager manager, long id) {
        ((Map<?, ?>) get(manager, "pendingMutationFences")).remove(id);
    }

    /** Publishes one CONFIRMED status flip (round-63: the epoch bump lives here). */
    public static void publishStatus(BaselineManager manager, BaselinePlan plan,
            org.apache.doris.nereids.spm.BaselineStatus status, long updateTime) {
        invoke(manager, "publishStatus",
                new Class<?>[] {BaselinePlan.class,
                        org.apache.doris.nereids.spm.BaselineStatus.class, long.class},
                plan, status, updateTime);
    }

    /** Models the publication of a successful flip with an unreadable durable row. */
    public static void publishStatusAndFence(BaselineManager manager, BaselinePlan plan,
            org.apache.doris.nereids.spm.BaselineStatus status, long updateTime) {
        invoke(manager, "publishStatusAndFence",
                new Class<?>[] {BaselinePlan.class,
                        org.apache.doris.nereids.spm.BaselineStatus.class, long.class},
                plan, status, updateTime);
    }

    /** Holds one unresolved mutation window open (round-63: the pre-snapshot settlement). */
    public static boolean holdUnresolvedMutationWindow(BaselineManager manager, long tick,
            BaselinePlan row) {
        return (Boolean) invoke(manager, "holdUnresolvedMutationWindow",
                new Class<?>[] {long.class, BaselinePlan.class}, tick, row);
    }

    /** Drives the pre-snapshot settlement of held mutation windows (round-63). */
    public static void settleHeldMutationWindowsBeforeSnapshot(BaselineManager manager) {
        invoke(manager, "settleHeldMutationWindowsBeforeSnapshot", new Class<?>[0]);
    }

    /** readStableRawSnapshot with the pre-attempt settlement callback (round-63). */
    public static Map<Long, List<BaselinePlan>> readStableRawSnapshotWithSettle(
            BaselineManager.SnapshotPageReader reader,
            BaselineManager.SnapshotFenceReader fenceReader, Runnable settleBeforeAttempt) {
        return (Map<Long, List<BaselinePlan>>) invokeStatic("readStableRawSnapshot",
                new Class<?>[] {BaselineManager.SnapshotPageReader.class,
                        BaselineManager.SnapshotFenceReader.class, Runnable.class},
                reader, fenceReader, settleBeforeAttempt);
    }

    public static void setMutationTickSalt(long salt) {
        staticFieldSet("mutationTickSalt", salt);
    }

    private static void staticFieldSet(String name, Object value) {
        try {
            field(name).set(null, value);
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    // ==================== test drivers ====================

    public static void scheduleAsyncLoad(BaselineManager manager) {
        invoke(manager, "scheduleAsyncLoad", new Class<?>[0]);
    }

    public static void invalidatePublishedStore(BaselineManager manager) {
        invoke(manager, "invalidatePublishedStore", new Class<?>[0]);
    }

    public static void writeHwmRecord(BaselineManager manager, long lastId, long tick, long pending) {
        invoke(manager, "writeHwmRecord", new Class<?>[] {long.class, long.class, long.class, boolean.class},
                lastId, tick, pending, true);
    }

    // ==================== reads ====================

    public static long compactIdWatermark(BaselineManager manager) {
        return (Long) invoke(manager, "readCompactIdWatermark", new Class<?>[0]);
    }

    public static BaselineManager.SnapshotFence snapshotFence(BaselineManager manager) {
        return (BaselineManager.SnapshotFence) invoke(manager, "readSnapshotFence", new Class<?>[0]);
    }

    public static BaselineManager.SnapshotFenceReader fenceReader(BaselineManager manager) {
        return () -> snapshotFence(manager);
    }

    public static Set<String> droppedIdentities(BaselineManager manager, Collection<Long> ids, boolean durableOnly) {
        String name = durableOnly ? "readDroppedIdentitiesDurable" : "readDroppedIdentities";
        return (Set<String>) invoke(manager, name, new Class<?>[] {Collection.class}, ids);
    }

    public static Map<Long, BaselinePlan> collectFilteredSnapshot(BaselineManager manager,
            BaselineManager.SnapshotPageReader reader) {
        int pageSize = ((Number) staticValue("SNAPSHOT_PAGE_SIZE")).intValue();
        Map<Long, List<BaselinePlan>> rows = collectSnapshotRows(reader, pageSize, new AtomicLong());
        return (Map<Long, BaselinePlan>) invoke(manager, "filterResurrectedRowsById",
                new Class<?>[] {Map.class}, rows);
    }

    public static Map<Long, BaselinePlan> readStableSnapshot(BaselineManager.SnapshotPageReader reader,
            BaselineManager.SnapshotFenceReader fenceReader) {
        Map<Long, List<BaselinePlan>> rows = readStableRawSnapshotWithSettle(reader, fenceReader, null);
        return (Map<Long, BaselinePlan>) invokeStatic("collapseSnapshotRows", new Class<?>[] {Map.class}, rows);
    }

    public static Map<Long, BaselinePlan> collectSnapshotPages(BaselineManager.SnapshotPageReader reader,
            int pageSize) {
        return collectSnapshotPages(reader, pageSize, new AtomicLong());
    }

    public static Map<Long, BaselinePlan> collectSnapshotPages(BaselineManager.SnapshotPageReader reader,
            int pageSize, AtomicLong rowsReadSink) {
        Map<Long, List<BaselinePlan>> rows = collectSnapshotRows(reader, pageSize, rowsReadSink);
        return (Map<Long, BaselinePlan>) invokeStatic("collapseSnapshotRows", new Class<?>[] {Map.class}, rows);
    }

    public static Map<Long, List<BaselinePlan>> collectSnapshotRows(BaselineManager.SnapshotPageReader reader,
            int pageSize, AtomicLong rowsReadSink) {
        return (Map<Long, List<BaselinePlan>>) invokeStatic("collectSnapshotRows",
                new Class<?>[] {BaselineManager.SnapshotPageReader.class, int.class, AtomicLong.class,
                        BaselineManager.SnapshotCompletion.class}, reader, pageSize, rowsReadSink, null);
    }

    public static String snapshotPageSql(Long pageStart, long offset) {
        return (String) invokeStatic("snapshotPageSql", new Class<?>[] {Long.class, long.class}, pageStart, offset);
    }

    public static boolean hasUnseenDurableIds(BaselineManager manager, long tableWatermark) {
        return (Boolean) invoke(manager, "hasUnseenDurableIds", new Class<?>[] {long.class}, tableWatermark);
    }

    // ==================== static helpers ====================

    public static long internalIoMode() {
        try {
            Class<?> ioType = Class.forName("org.apache.doris.nereids.spm.manager.BaselineManager$InternalIo");
            InvocationHandler handler = (proxy, method, args) -> SqlModeHelper.currentMode();
            Object body = Proxy.newProxyInstance(ioType.getClassLoader(), new Class<?>[] {ioType}, handler);
            return (Long) method(MANAGER, "inInternalIoMode", ioType).invoke(null, body);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    public static BaselinePlan parsePersistedRow(ResultRow row) {
        return (BaselinePlan) invokeStatic("parsePersistedRow", new Class<?>[] {ResultRow.class}, row);
    }

    public static BaselinePlan pickDurableWinner(BaselinePlan first, BaselinePlan second) {
        return (BaselinePlan) invokeStatic("pickDurableWinner",
                new Class<?>[] {BaselinePlan.class, BaselinePlan.class}, first, second);
    }

    public static boolean observedInsertRowIsOurs(BaselineManager manager, BaselinePlan plan) {
        return (Boolean) invoke(manager, "observedInsertRowIsOurs", new Class<?>[] {BaselinePlan.class}, plan);
    }

    public static long tombstoneSeqId(long baselineId) {
        return (Long) invokeStatic("tombstoneSeqId", new Class<?>[] {long.class}, baselineId);
    }

    public static boolean insertWroteRows(long affectedRows) {
        return (Boolean) invokeStatic("insertWroteRows", new Class<?>[] {long.class}, affectedRows);
    }

    public static String toTs(long epochMillis) {
        return (String) invokeStatic("toTs", new Class<?>[] {long.class}, epochMillis);
    }

    public static String droppedMarkerInsertSql() {
        return (String) staticValue("INSERT_SEQ_STATE_SQL");
    }

    public static String droppedMarkerReadSql() {
        return (String) staticValue("SELECT_SEQ_DROPPED_SQL");
    }

    public static String pendingSeqLookupSql() {
        return (String) staticValue("SELECT_COMPACT_SEQ_SQL");
    }

    public static String[] pruneHwmSql() {
        return new String[] {
                (String) staticValue("PRUNE_HWM_SQL"),
                (String) staticValue("PRUNE_HWM_SAME_WATERMARK_SQL"),
                (String) staticValue("PRUNE_HWM_OPEN_SQL")};
    }

    public static String pendingWindowReadSql() {
        return (String) staticValue("SELECT_PENDING_TICK_SQL");
    }

    public static String[] mutationWindowClockSql() {
        return new String[] {
                (String) staticValue("MUTATION_WINDOW_CUTOFF"),
                (String) staticValue("SELECT_CLOCK_SQL"),
                (String) staticValue("EXPIRED_MUTATION_WINDOWS"),
                (String) staticValue("INSERT_HWM_SQL")};
    }
}
