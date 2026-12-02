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

package org.apache.doris.connector.lance;

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * What a read selects on a Lance table: the latest version of the main chain or of a branch, a version or the
 * version at a time on one of them ({@code FOR VERSION AS OF} / {@code FOR TIME AS OF}, optionally inside an
 * {@code @branch}), or a tag, which determines its own branch and version.
 */
final class LanceRefSelector {
    /** Lance's name for the main chain: {@code @branch(main)} reads the main chain, which has no tree/ directory. */
    static final String MAIN_BRANCH = "main";

    private static final LanceRefSelector LATEST = new LanceRefSelector(null, null, -1, -1, null);

    private final String tag;
    private final String branch;
    private final long version;
    private final long timestampMillis;
    private final String requestedTime;

    private LanceRefSelector(String tag, String branch, long version, long timestampMillis, String requestedTime) {
        this.tag = tag;
        this.branch = branch;
        this.version = version;
        this.timestampMillis = timestampMillis;
        this.requestedTime = requestedTime;
    }

    /** The latest version of the main chain. */
    static LanceRefSelector latest() {
        return LATEST;
    }

    /** The latest version of {@code branch}, or of the main chain when it is empty. */
    static LanceRefSelector latest(Optional<String> branch) {
        return branch.isPresent() ? new LanceRefSelector(null, branch.get(), -1, -1, null) : LATEST;
    }

    /** {@code version} of {@code branch}, or of the main chain when it is empty. Lance versions start at 1. */
    static LanceRefSelector version(Optional<String> branch, long version) {
        return new LanceRefSelector(null, branch.orElse(null), version, -1, null);
    }

    /**
     * The version of {@code branch}, or of the main chain when it is empty, committed last at or before
     * {@code timestampMillis}.
     *
     * @param requestedTime the user's {@code FOR TIME AS OF} text, echoed in error messages
     */
    static LanceRefSelector atTime(Optional<String> branch, long timestampMillis, String requestedTime) {
        return new LanceRefSelector(null, branch.orElse(null), -1, timestampMillis,
                Objects.requireNonNull(requestedTime, "requestedTime"));
    }

    /** The version a tag points at, on the chain of that version. */
    static LanceRefSelector tag(String tag) {
        return new LanceRefSelector(Objects.requireNonNull(tag, "tag"), null, -1, -1, null);
    }

    /** What {@code handle} reads: its pinned version, or the latest one, of its branch or the main chain. */
    static LanceRefSelector of(LanceTableHandle handle) {
        return handle.getVersion().isPresent() ? version(handle.getBranch(), handle.getVersion().getAsLong())
                : latest(handle.getBranch());
    }

    Optional<String> getTag() {
        return Optional.ofNullable(tag);
    }

    /** The branch the selector names; empty for the main chain and for a tag, whose branch the tag decides. */
    Optional<String> getBranch() {
        return Optional.ofNullable(branch);
    }

    /** The version {@code FOR VERSION AS OF} names; empty otherwise. */
    OptionalLong getVersion() {
        return version > 0 ? OptionalLong.of(version) : OptionalLong.empty();
    }

    /** Whether the selector is a {@code FOR TIME AS OF}. */
    boolean isTime() {
        return requestedTime != null;
    }

    long getTimestampMillis() {
        return timestampMillis;
    }

    String getRequestedTime() {
        return requestedTime;
    }

    /** The latest version of the main chain. */
    boolean isLatestMain() {
        return tag == null && branch == null && version <= 0 && requestedTime == null;
    }
}
