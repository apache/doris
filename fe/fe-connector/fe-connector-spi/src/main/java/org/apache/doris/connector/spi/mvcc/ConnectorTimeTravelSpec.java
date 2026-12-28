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

package org.apache.doris.connector.spi.mvcc;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Immutable, source-agnostic description of an explicit time-travel request that
 * fe-core extracts from the SQL and hands to the connector to resolve into a
 * pinned {@link ConnectorMvccSnapshot}.
 *
 * <p>fe-core performs only source-agnostic dispatch/extraction (deciding the
 * {@link Kind}, splitting out the raw string / params, and the digital flag for
 * timestamps); the connector owns ALL provider-specific parsing (e.g. paimon
 * snapshot-id lookup, datetime parsing, tag/branch resolution, incremental
 * window validation).</p>
 *
 * <p>Each {@link Kind} maps to a piece of Doris time-travel syntax:</p>
 * <ul>
 *   <li>{@link Kind#SNAPSHOT_ID} &mdash; {@code FOR VERSION AS OF <id>} (numeric):
 *       {@code stringValue} holds the snapshot-id digits.</li>
 *   <li>{@link Kind#VERSION_REF} &mdash; {@code FOR VERSION AS OF '<name>'} (non-numeric):
 *       {@code stringValue} holds a ref name the connector resolves per its own
 *       semantics (e.g. iceberg: a branch OR a tag; paimon: a tag).</li>
 *   <li>{@link Kind#TIMESTAMP} &mdash; {@code FOR TIME AS OF <expr>}:
 *       {@code stringValue} holds either an epoch-millis literal (when
 *       {@code digital} is {@code true}) or a datetime string to be parsed by
 *       the connector (when {@code digital} is {@code false}).</li>
 *   <li>{@link Kind#TAG} &mdash; {@code @tag('name')} scan param:
 *       {@code stringValue} holds the tag name.</li>
 *   <li>{@link Kind#BRANCH} &mdash; {@code @branch('name')} scan param:
 *       {@code stringValue} holds the branch name.</li>
 *   <li>{@link Kind#INCREMENTAL} &mdash; {@code @incr(...)} scan param:
 *       {@code stringValue} is {@code null} and {@code incrementalParams}
 *       carries the raw key/value window arguments.</li>
 *   <li>{@link Kind#OPTIONS} &mdash; {@code @options(...)} scan param:
 *       {@code stringValue} is {@code null} and {@code incrementalParams}
 *       carries the raw key/value source-native scan options.</li>
 * </ul>
 *
 * <p>A {@link Kind#SNAPSHOT_ID}, {@link Kind#VERSION_REF} or {@link Kind#TIMESTAMP} spec may be qualified with
 * the branch an {@code @branch('name')} on the same relation names ({@link #withinBranch}), for
 * {@code t@branch('dev') FOR VERSION AS OF 2}. fe-core qualifies a spec only for a connector that declares
 * {@code ConnectorCapability.SUPPORTS_BRANCH_TIME_TRAVEL}, which then resolves the version or the time on that
 * branch.</p>
 */
public final class ConnectorTimeTravelSpec {

    /** Which flavor of explicit time-travel this spec describes. */
    public enum Kind {
        /** {@code FOR VERSION AS OF <id>} (numeric value): a snapshot id. */
        SNAPSHOT_ID,
        /**
         * {@code FOR VERSION AS OF '<name>'} (non-numeric value): a named ref the connector
         * resolves per its own semantics. fe-core does NOT pre-decide whether the name is a
         * tag or a branch — that is source-specific (iceberg accepts a branch OR a tag; paimon
         * resolves it as a tag). Distinct from {@link #TAG}, which is the explicit
         * {@code @tag('name')} scan param (tag-only).
         */
        VERSION_REF,
        /** {@code FOR TIME AS OF <expr>}. */
        TIMESTAMP,
        /** {@code @tag('name')}. */
        TAG,
        /** {@code @branch('name')}. */
        BRANCH,
        /** {@code @incr(...)}. */
        INCREMENTAL,
        /**
         * {@code @options(...)}: relation-scoped, source-native scan options. Unlike every other
         * kind, fe-core does not even know the option vocabulary — the connector validates the keys
         * and resolves them into an immutable pin, so two relations over the same table can select
         * different versions within one statement.
         */
        OPTIONS
    }

    private final Kind kind;
    private final String stringValue;
    private final boolean digital;
    private final Map<String, String> incrementalParams;
    private final Long latestSnapshotFence;
    private final String branch;

    private ConnectorTimeTravelSpec(Kind kind, String stringValue, boolean digital,
            Map<String, String> incrementalParams, Long latestSnapshotFence) {
        this(kind, stringValue, digital, incrementalParams, latestSnapshotFence, null);
    }

    private ConnectorTimeTravelSpec(Kind kind, String stringValue, boolean digital,
            Map<String, String> incrementalParams, Long latestSnapshotFence, String branch) {
        this.kind = kind;
        this.stringValue = stringValue;
        this.digital = digital;
        this.incrementalParams = (incrementalParams == null || incrementalParams.isEmpty())
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new HashMap<>(incrementalParams));
        this.latestSnapshotFence = latestSnapshotFence;
        this.branch = branch;
    }

    /**
     * {@code FOR VERSION AS OF <id>}: pin by snapshot id.
     *
     * @param idDigits the snapshot-id digits (connector parses to a number)
     */
    public static ConnectorTimeTravelSpec snapshotId(String idDigits) {
        Objects.requireNonNull(idDigits, "idDigits");
        return new ConnectorTimeTravelSpec(Kind.SNAPSHOT_ID, idDigits, false, null, null);
    }

    /**
     * {@code FOR VERSION AS OF '<name>'} (non-numeric): pin to a named ref. The connector
     * resolves {@code name} per its own semantics (iceberg: a branch OR a tag; paimon: a tag).
     * fe-core does not pre-decide tag-vs-branch — that distinguishes this from {@link #tag(String)}
     * (the explicit {@code @tag('name')}, which is tag-only).
     *
     * @param name the ref name (branch or tag, source-resolved)
     */
    public static ConnectorTimeTravelSpec versionRef(String name) {
        Objects.requireNonNull(name, "name");
        return new ConnectorTimeTravelSpec(Kind.VERSION_REF, name, false, null, null);
    }

    /**
     * {@code FOR TIME AS OF <expr>}: pin by wall-clock time.
     *
     * @param value   epoch-millis literal when {@code digital} is true, otherwise a
     *                datetime string the connector parses with the session time zone
     * @param digital whether {@code value} is already epoch-millis
     */
    public static ConnectorTimeTravelSpec timestamp(String value, boolean digital) {
        Objects.requireNonNull(value, "value");
        return new ConnectorTimeTravelSpec(Kind.TIMESTAMP, value, digital, null, null);
    }

    /**
     * {@code @tag('name')}: pin to a named tag.
     *
     * @param name the tag name
     */
    public static ConnectorTimeTravelSpec tag(String name) {
        Objects.requireNonNull(name, "name");
        return new ConnectorTimeTravelSpec(Kind.TAG, name, false, null, null);
    }

    /**
     * {@code @branch('name')}: pin to a named branch.
     *
     * @param name the branch name
     */
    public static ConnectorTimeTravelSpec branch(String name) {
        Objects.requireNonNull(name, "name");
        return new ConnectorTimeTravelSpec(Kind.BRANCH, name, false, null, null);
    }

    /**
     * {@code @incr(...)}: incremental read over a window described by
     * {@code rawParams}. The connector validates and interprets the window keys.
     *
     * @param rawParams the raw key/value window arguments (defensively copied)
     */
    public static ConnectorTimeTravelSpec incremental(Map<String, String> rawParams) {
        Objects.requireNonNull(rawParams, "rawParams");
        return new ConnectorTimeTravelSpec(Kind.INCREMENTAL, null, false, rawParams, null);
    }

    /**
     * {@code @options(...)}: relation-scoped, source-native scan options. The connector validates
     * the option vocabulary and resolves the options into a pinned snapshot.
     *
     * @param rawParams the raw key/value scan options (defensively copied)
     */
    public static ConnectorTimeTravelSpec options(Map<String, String> rawParams) {
        Objects.requireNonNull(rawParams, "rawParams");
        return new ConnectorTimeTravelSpec(Kind.OPTIONS, null, false, rawParams, null);
    }

    public static ConnectorTimeTravelSpec options(
            Map<String, String> rawParams, long latestSnapshotFence) {
        Objects.requireNonNull(rawParams, "rawParams");
        return new ConnectorTimeTravelSpec(
                Kind.OPTIONS, null, false, rawParams, latestSnapshotFence);
    }

    /** The flavor of this spec; never null. */
    public Kind getKind() {
        return kind;
    }

    /**
     * The snapshot-id digits / timestamp expression / tag name / branch name,
     * depending on {@link #getKind()}. {@code null} for {@link Kind#INCREMENTAL}.
     */
    public String getStringValue() {
        return stringValue;
    }

    /**
     * Only meaningful for {@link Kind#TIMESTAMP}: {@code true} means
     * {@link #getStringValue()} is already epoch-millis, {@code false} means it is
     * a datetime string the connector must parse. Always {@code false} otherwise.
     */
    public boolean isDigital() {
        return digital;
    }

    /**
     * The raw incremental window arguments; non-empty only for
     * {@link Kind#INCREMENTAL}, an unmodifiable empty map otherwise. Never null.
     */
    public Map<String, String> getIncrementalParams() {
        return kind == Kind.INCREMENTAL ? incrementalParams : Collections.emptyMap();
    }

    /**
     * The raw source-native scan options; non-empty only for {@link Kind#OPTIONS}, an unmodifiable
     * empty map otherwise. Never null. Shares {@link #incrementalParams}' storage because the two
     * kinds are mutually exclusive on a relation (one scan-param clause per relation), but is
     * exposed separately so a reader is never misled about which kind the map belongs to.
     */
    public Map<String, String> getOptions() {
        return kind == Kind.OPTIONS ? incrementalParams : Collections.emptyMap();
    }

    public OptionalLong getLatestSnapshotFence() {
        return latestSnapshotFence == null
                ? OptionalLong.empty()
                : OptionalLong.of(latestSnapshotFence);
    }

    /**
     * This {@link Kind#SNAPSHOT_ID}, {@link Kind#VERSION_REF} or {@link Kind#TIMESTAMP} spec, resolved inside
     * {@code branchName}: {@code @branch('branchName') FOR VERSION AS OF ...} / {@code FOR TIME AS OF ...}.
     *
     * @param branchName the branch name of the relation's {@code @branch}
     * @throws IllegalStateException for any other kind, or a spec already qualified with a branch
     */
    public ConnectorTimeTravelSpec withinBranch(String branchName) {
        Objects.requireNonNull(branchName, "branchName");
        if (kind != Kind.SNAPSHOT_ID && kind != Kind.VERSION_REF && kind != Kind.TIMESTAMP) {
            throw new IllegalStateException("A " + kind + " time-travel spec cannot be qualified with a branch");
        }
        if (branch != null) {
            throw new IllegalStateException("The time-travel spec is already qualified with branch " + branch);
        }
        return new ConnectorTimeTravelSpec(kind, stringValue, digital, incrementalParams, latestSnapshotFence,
                branchName);
    }

    /**
     * The branch a {@link Kind#SNAPSHOT_ID}, {@link Kind#VERSION_REF} or {@link Kind#TIMESTAMP} spec is resolved
     * in ({@link #withinBranch}); empty when it selects on the table's main chain, and always for the other kinds,
     * a {@link Kind#BRANCH} spec included, which carries its branch in {@link #getStringValue()}.
     */
    public Optional<String> getBranch() {
        return Optional.ofNullable(branch);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ConnectorTimeTravelSpec)) {
            return false;
        }
        ConnectorTimeTravelSpec that = (ConnectorTimeTravelSpec) o;
        return digital == that.digital
                && kind == that.kind
                && Objects.equals(stringValue, that.stringValue)
                && incrementalParams.equals(that.incrementalParams)
                && Objects.equals(latestSnapshotFence, that.latestSnapshotFence)
                && Objects.equals(branch, that.branch);
    }

    @Override
    public int hashCode() {
        return Objects.hash(kind, stringValue, digital, incrementalParams, latestSnapshotFence, branch);
    }

    @Override
    public String toString() {
        return "ConnectorTimeTravelSpec{"
                + "kind=" + kind
                + ", stringValue=" + stringValue
                + ", digital=" + digital
                + ", incrementalParams=" + incrementalParams
                + ", latestSnapshotFence=" + latestSnapshotFence
                + ", branch=" + branch
                + '}';
    }
}
