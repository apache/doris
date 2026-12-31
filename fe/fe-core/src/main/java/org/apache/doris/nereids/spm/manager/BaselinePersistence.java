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
import org.apache.doris.nereids.spm.BaselineStatus;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The durable layer of BaselineManager: every internal-table statement the
 * manager issues, expressed as semantic operations.
 *
 * The production implementation
 * (BaselineManager.TablePersistence) executes the SQL against
 * __internal_schema.spm_baselines and its companion tables; unit tests may bind
 * an isolated manager to a substituted implementation (a Mockito mock or a test-local
 * fixture) through BaselineManager.BaselineManager(BaselinePersistence,
 * BaselineClusterGateway, java.util.function.LongSupplier).
 *
 * Defaults are chosen so that a SIMULATED store (a test double whose scenario does not
 * model a particular aspect) degrades to the historically "synchronous store" behavior:
 * reads answer empty, writes succeed silently, and visibility / mutation-clock probes
 * answer "settled" - the manager's exact protocols still run unchanged when an
 * implementation overrides the corresponding methods.
 */
public interface BaselinePersistence {

    /**
     * One unit of the sequence table's identity records
     * (see the manager's allocation / tombstone protocol): the id, the instant it was
     * reserved and what the record REPRESENTS - an ambiguous-create marker
     * (unconfirmed), a tombstone (dropped) or the plain pre-INSERT
     * reservation of every create.
     */
    final class SeqReservation {
        final long id;
        final long reserveTimeMicros;
        final boolean unconfirmed;
        final boolean dropped;

        public SeqReservation(long id, long reserveTimeMicros) {
            this(id, reserveTimeMicros, true, false);
        }

        public SeqReservation(long id, long reserveTimeMicros, boolean unconfirmed,
                boolean dropped) {
            this.id = id;
            this.reserveTimeMicros = reserveTimeMicros;
            this.unconfirmed = unconfirmed;
            this.dropped = dropped;
        }

        public long id() {
            return id;
        }

        public long reserveTimeMicros() {
            return reserveTimeMicros;
        }

        public boolean unconfirmed() {
            return unconfirmed;
        }

        public boolean dropped() {
            return dropped;
        }
    }

    /** Outcome of one durable identity probe (see probeRow). */
    enum DurablePresence {
        PRESENT, ABSENT, UNKNOWN
    }

    /**
     * Whether a durable backing store is behind this manager: durable reads (by-hash /
     * snapshot / eviction) are available, write routing is active and the mutation
     * window protocol runs. The live implementation answers the internal-schema
     * configuration (false in unit tests whose FE runs without the internal schema db);
     * substituted stores decide for their scenario.
     */
    default boolean isDurable() {
        return false;
    }

    /** Cloud reads must be bracketed by authoritative versions of the three SPM tables. */
    default boolean usesCloudVersions() {
        return false;
    }

    default Map<Long, Long> readCloudVersions() {
        throw new UnsupportedOperationException("Cloud version reads are not supported");
    }

    /** Foreground reads share the same deadline on both sides of the hash read. */
    default Map<Long, Long> readCloudVersions(long deadlineMillis) {
        BaselineManager.remainingReadTimeout(deadlineMillis);
        Map<Long, Long> result = readCloudVersions();
        BaselineManager.remainingReadTimeout(deadlineMillis);
        return result;
    }

    /**
     * Whether durable by-hash and snapshot reads are available for matching and SHOW. Defaults to isDurable;
     * substituted stores can override it when they model writes without those reads.
     */
    default boolean hashReadsAvailable() {
        return isDurable();
    }

    /**
     * Whether the store MODELS the id-reservation readback: the allocation watermark plus
     * the identity's latest record (see readReservationView).
     *
     * This is a STATIC CAPABILITY of the store implementation, never a dynamic value. It
     * used to be inferred from a readback VALUE (sequenceWatermark <= 0), which
     * is wrong in the exact case the proof exists for: a fresh cluster's LAGGING readback
     * answers 0 while the reservation the CREATE must prove is simply not published yet,
     * so the proof was skipped and a successor handed the same id out twice - two ENABLED
     * rows then published under one id. Never turn this back into a value probe.
     *
     * The create's ownership proof (see BaselineManager.confirmReservationReadable) is
     * skipped for a store that answers false: the scripted collision / status stores
     * stand in for the WHOLE protocol instead of modelling its reads.
     */
    default boolean reservationReadsAvailable() {
        return false;
    }

    // row reads.

    /**
     * Returns raw durable rows for an id. The rebuildTrees flag requests reconstruction of transient trees instead
     * of scalar-only decoding. The caller applies tombstone filtering separately.
     */
    default List<BaselinePlan> readRowsById(long id, boolean rebuildTrees) {
        return List.of();
    }

    /**
     * The COMPLETE row set of one bindSqlHash (the matching-path cache miss), already
     * tombstone-filtered - every baseline of that bind_sql whatever its status.
     */
    default List<BaselinePlan> readRowsByHash(long hash) {
        return List.of();
    }

    /**
     * Reads raw rows of a hash bucket with the supplied statement timeout in seconds. The manager checks
     * tombstones separately using the remaining matching budget. The default delegates to the untimed overload.
     */
    default List<BaselinePlan> readRowsByHash(long hash, int timeoutSeconds) {
        return readRowsByHash(hash);
    }

    /**
     * Returns a stable snapshot keyed by id after durable-row filtering and duplicate resolution. The manager
     * applies its publication, generation and mutation-fence checks before publishing it.
     */
    default Map<Long, BaselinePlan> readSnapshot() {
        return Map.of();
    }

    /**
     * Whether the durable table holds a row with this (id, key) AND - when
     * status is given - the expected status, the schema fingerprint (when given)
     * and the REQUIRED stored instant (when given; the attempted instant of a fresh write
     * is strictly later than every row it met, see the manager's status bump). A read
     * that cannot answer is UNKNOWN - never ABSENT.
     */
    default DurablePresence probeRow(long id, String bindSqlDigest, String planSql,
            BaselineStatus status, String schemaFingerprint, Long requiredUpdateTimeMicros) {
        return DurablePresence.UNKNOWN;
    }

    /**
     * Number of durable rows carrying (id, status) AND the identity's schema
     * fingerprint (the status reconciliation / confirmation count).
     */
    default int countByIdAndStatus(long id, String schemaFingerprint, BaselineStatus status) {
        return 0;
    }

    /**
     * Whether the row just written is READABLE (the insert-visibility confirmation): the
     * identity, the attempted status and the ATTEMPTED stored instant all match. A
     * simulated store is synchronous by default (answer true); the check is polled by
     * the caller, so an implementation modeling a publication window may answer false
     * for a bounded number of probes.
     */
    default boolean isRowReadable(BaselinePlan plan) {
        return true;
    }

    /**
     * Whether the identity's durable rows are ABSENT (the delete confirmation, see
     * isRowReadable for the probing convention).
     */
    default boolean isRowGone(BaselinePlan plan) {
        return true;
    }

    /** Whether the exact version targeted by the status cleanup delete is absent. */
    default boolean isStatusRowGone(BaselinePlan plan, BaselineStatus status, long oldUpdateTimeMicros) {
        return true;
    }

    /**
     * The newest stored update_time of THIS id's rows, in epoch MICROSECONDS (0 = none).
     *
     * MICROSECONDS are the SPM time unit of every stored instant: the internal columns are
     * TIMESTAMPTZ(6) (see InternalSchema.SPM_TIMESTAMP_SCALE), the writers take their now
     * from a microsecond clock, and every durable-order comparison of the status-flip
     * protocol - "no newer row of this id exists" (see
     * BaselineManager.conditionalStatusInsertSql) and "this is the version I complete" (see
     * deleteByIdAndStatusSql) - is made against the EXACT instant. A coarser unit would be
     * strictly EARLIER than the row it was derived from, so those comparisons would see the
     * id's own row as a newer write and void themselves.
     *
     * Parameter id: the baseline id
     * Returns: the newest stored instant in epoch microseconds
     */
    default long newestStoredUpdateMicros(long id) {
        return 0;
    }

    // row writes.

    /** Inserts one baseline row (the create path, after its id was reserved). */
    default void insert(BaselinePlan plan) {
    }

    /**
     * The INSERT half of a status flip, CONDITIONAL on the previous-status row: returns
     * false when the conditional statement matched no row (a concurrent DROP / flip won)
     * and wrote nothing. The default is unconditional (a substituted store that models
     * no conditional insert keeps its historic behavior).
     */
    default boolean insertIfPreviousPresent(BaselinePlan plan, BaselineStatus previousStatus) {
        insert(plan);
        return true;
    }

    /**
     * As insertIfPreviousPresent, with the DURABLE ORDER attached: the statement must also
     * observe that no NEWER row of the id exists, so a stalled earlier flip cannot land after
     * a successor already moved the intent (see
     * BaselineManager.conditionalStatusInsertSql).
     *
     * Parameter plan: the new-status row
     * Parameter previousStatus: the status the flip starts from
     * Parameter previousUpdateMicros: the stored INSTANT the flip is based on, in epoch
     *                             microseconds
     *                             (0 = unknown)
     * Returns: whether a row was written
     */
    default boolean insertIfPreviousPresent(BaselinePlan plan, BaselineStatus previousStatus,
            long previousUpdateMicros) {
        return insertIfPreviousPresent(plan, previousStatus);
    }

    /** Identity-scoped delete (id + digest + planSql + fingerprint). */
    default void deleteByIdentity(BaselinePlan plan) {
    }

    /**
     * Removes the old-status row of a flip, bound to the stored VERSION of the row the
     * flip completes (the plan's identity scopes the predicate; see the manager's
     * deleteByIdAndStatusSql): only that row is removed; 0 = not bound.
     */
    default void deleteByIdAndStatus(BaselinePlan plan, BaselineStatus status,
            long oldUpdateTimeMicros) {
    }

    /**
     * Reclaims the SUPERSEDED versions of one baseline identity: every row of the id whose
     * stored instant is strictly EARLIER than keepFromMicros (see
     * BaselineManager.persistNoOpStatusIntent).
     *
     * A successful no-op ALTER appends an ordering-intent row and nothing ever removed the
     * earlier ones, so one baseline accumulated unbounded durable rows - and every cold match
     * re-parsed ALL of them before collapsing by id. The predicate preserves the intent row
     * itself and every NEWER concurrent version.
     *
     * Parameter identity: the baseline identity scoping the delete (id, digest, plan text,
     *                       fingerprint)
     * Parameter keepFromMicros: the stored instant (epoch microseconds) to keep from
     *                       (0 = nothing to prune)
     */
    default void pruneSupersededVersions(BaselinePlan identity, long keepFromMicros) {
    }

    /**
     * How many versions of one baseline identity are still READABLE below a stored instant -
     * the visibility probe of a prune (see BaselineManager.confirmPruneVisible). SQL OK only
     * proves the DELETE was dispatched, and a paginated snapshot reader could still step
     * over a row it removes.
     *
     * Parameter identity: the identity scoping the read
     * Parameter keepFromMicros: the stored instant the prune keeps from
     * Returns: the count of older readable versions (0 = none / a store that models no
     *         versions, -1 = the store cannot answer)
     */
    default long countVersionsBefore(BaselinePlan identity, long keepFromMicros) {
        return 0;
    }

    // id allocation / identity records.

    /** The baselines table's own MAX(id) (see the manager's "Id source"). */
    default long tableWatermark() {
        return 0;
    }

    /**
     * The id ALLOCATION watermark: the compact high-water-mark record reconciled with the
     * sequence reservation tail (and the legacy history on a cluster that predates the
     * compact record).
     */
    default long sequenceWatermark() {
        return 0;
    }

    /**
     * Durably reserves an allocated id BEFORE its baseline row is written: records the
     * high-water mark, appends the identity-carrying reservation and flips the compact
     * identity slot (strict - a failed reservation fails the CREATE).
     */
    default void reserveId(long id, String bindSqlDigest, long planSqlHash, long reserveTimeMicros) {
    }

    /**
     * Records the durable marker of an AMBIGUOUS create (unconfirmed = 1): a retry on
     * another FE defers on it instead of allocating a second id. Best effort.
     */
    default void notePendingSeqState(String bindSqlDigest, long planSqlHash, long id,
            long atMillis) {
    }

    /**
     * The identity's LATEST reservation record (plain reservation / unconfirmed marker /
     * tombstone), or null when the store holds none (see SeqReservation).
     *
     * The answer is deliberately IDENTITY-scoped, not write-scoped: it tells a caller what
     * a SUCCESSOR would conclude about this identity right now, which is exactly what the
     * create's ownership proof asks (see readReservationView), and what the
     * defer / adopt / condemn decision of a retried CREATE needs. It used to be named
     * pendingSeqReservation, which read as "only for a pending create" although the proof
     * uses it too.
     *
     * Parameter bindSqlDigest: the identity's canonical bind digest
     * Parameter planSqlHash: the identity's plan SQL hash
     * Returns: the latest record, or null
     */
    default SeqReservation readLatestReservation(String bindSqlDigest, long planSqlHash) {
        return null;
    }

    /** Reads one identity without starting a statement after the rewrite deadline. */
    default SeqReservation readLatestReservation(String bindSqlDigest, long planSqlHash, long deadlineMillis) {
        BaselineManager.remainingReadTimeout(deadlineMillis);
        return readLatestReservation(bindSqlDigest, planSqlHash);
    }

    /**
     * Reads compact identity records for requested slots in a batch. Unanswered slots can use the single-identity
     * history fallback. The default returns an empty map and performs no read. Snapshot filtering invokes this
     * outside the state lock, with writer serialization where repair is required.
     */
    default Map<Long, SeqReservation> readLatestReservations(Collection<Long> compactIds,
            int timeoutSeconds) {
        return Map.of();
    }

    /**
     * One reservation VIEW of an identity: the allocation watermark plus the identity's
     * latest record - the two answers a successor / retry reads, taken as one value.
     *
     * The pair is NOT atomic, and does not need to be: the view only ever confirms what was
     * ALREADY written, and every caller re-reads it in a bounded loop (see
     * BaselineManager.confirmReservationReadable), so a view that misses either half just
     * makes the loop retry. Bundling it keeps the caller from composing the two reads by
     * hand, which made the confirmation look like an accident of the read interface.
     */
    final class ReservationView {
        private final long watermark;
        private final SeqReservation latest;

        public ReservationView(long watermark, SeqReservation latest) {
            this.watermark = watermark;
            this.latest = latest;
        }

        /** The allocation watermark a successor's CREATE reads (ids up to it are handed out). */
        public long watermark() {
            return watermark;
        }

        /** The identity's latest record, or null (see readLatestReservation). */
        public SeqReservation latest() {
            return latest;
        }

        /**
         * Whether the allocation watermark covers the id and the latest identity record has that id without a DROP
         * tombstone. Both plain reservations and unconfirmed-create markers satisfy this ownership check; either
         * makes the id visible as reserved to a successor.
         */
        public boolean showsReservation(long id) {
            return watermark >= id && latest != null && latest.id == id && !latest.dropped;
        }
    }

    /**
     * The reservation view one identity exposes RIGHT NOW (see ReservationView),
     * read through the SAME two reads a successor / a retry on another FE performs: the
     * allocation watermark (sequenceWatermark) and the identity lookup
     * (readLatestReservation).
     *
     * That equivalence is the WHOLE point: the create's ownership proof must assert the
     * visibility a successor will have, so it may not use a "more reliable" read of its
     * own - a private, cleaner read would prove something the successor does not see. The
     * live store therefore OVERRIDES this only to batch / share the two reads, never to
     * change their answers.
     *
     * Note the watermark half is not necessarily a pure read: the live implementation may
     * best-effort SEED the compact high-water-mark record while answering (see the
     * manager's readCompactIdWatermark). That is intended - the successor's own read would
     * do the same - but it means this method must not be called from a pure-read context
     * that cannot tolerate an internal-table write.
     *
     * Parameter bindSqlDigest: the identity's canonical bind digest
     * Parameter planSqlHash: the identity's plan SQL hash
     * Returns: the view a successor's two reads would assemble
     */
    default ReservationView readReservationView(String bindSqlDigest, long planSqlHash) {
        return new ReservationView(sequenceWatermark(),
                readLatestReservation(bindSqlDigest, planSqlHash));
    }

    /** Retires the unconfirmed marker(s) of one resolved ambiguous write. Best effort. */
    default void retirePendingSeqState(String bindSqlDigest, long planSqlHash, long markerId) {
    }

    /**
     * Appends one DROP TOMBSTONE (identity or id-scoped; an empty digest / 0 hash marks
     * the id-scoped form). Returns false when the append did not land - the caller then
     * keeps the identity masked in memory and retries.
     */
    default boolean appendDroppedMarker(long id, String bindSqlDigest, long planSqlHash,
            long atMillis) {
        return true;
    }

    /**
     * The DURABLE drop tombstones of the given ids as id|digest|planSqlHash /
     * id||0 keys. A read failure propagates (loads fail closed).
     */
    default Set<String> readDroppedIdentities(Collection<Long> ids) {
        return Set.of();
    }

    /**
     * readDroppedIdentities(Collection) with an explicit statement timeout: the
     * matching-path cache miss bounds its whole read - the rows AND the tombstone
     * filter - by the remaining rewrite budget (see readRowsByHash(long, int)).
     *
     * Parameter timeoutSeconds: the statement timeout in seconds (>= 1)
     */
    default Set<String> readDroppedIdentities(Collection<Long> ids, int timeoutSeconds) {
        return readDroppedIdentities(ids);
    }

    /** Reads the scoped tombstones within the matching attempt's deadline. */
    default Set<String> readDroppedIdentitiesBefore(Collection<Long> ids, long deadlineMillis) {
        return readDroppedIdentities(ids, BaselineManager.remainingReadTimeout(deadlineMillis));
    }

    // compact id high-water mark.

    /** The compact HWM slot's newest last_id (0 = no record). */
    default long readHwmRecord() {
        return 0;
    }

    /** The highest sequence reservation visible beyond floor (bounded read). */
    default long readSequenceTail(long floor) {
        return 0;
    }

    /** The legacy append-only history watermark (the pre-compact-record fallback). */
    default long readLegacySequenceWatermark() {
        return 0;
    }

    // mutation clock.

    /** The slot's [MAX(last_id), MAX(tick)]. */
    default long[] slotState() {
        return new long[] {0L, 0L};
    }

    /** The clock token: (MAX(tick), COUNT(*), SUM(tick), MAX(open window tick)). */
    default long[] clock() {
        return new long[] {0L, 0L, 0L, 0L};
    }

    /** Appends one high-water-mark / clock row. */
    default void appendHwmRecord(long lastId, long tick, long pending, String owner) {
    }

    /** Best-effort prune of the HWM rows the just-written one supersedes. */
    default void pruneHwmRecords(long lastId, long tick) {
    }

    /** Closes the OPEN window of one completed mutation (exact-row delete). */
    default void closeMutationWindow(long windowTick, String owner) {
    }

    /** The greatest watermark and tick of expired windows, or zeroes when none exist. */
    default long[] expiredMutationWindowState() {
        return new long[] {0L, 0L};
    }

    /** The greatest readable completed tick that carries at least this watermark. */
    default long coveringCompletedTick(long lastId) {
        return 0L;
    }

    /** Prunes expired windows within the watermark and clock bounds proven by the caller. */
    default void pruneExpiredMutationWindows(long lastId, long tick) {
    }

    /**
     * Counts readable OPEN markers matching the tick and owner (the
     * bounded read-back that makes the statement's dispatch conditional on the window
     * being shared). Substituted stores are synchronous: the default answers 1.
     */
    default long countVisiblePending(long tick, String owner) {
        return 1L;
    }
}
