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

package org.apache.doris.mtmv.ivm;

import org.apache.doris.changelog.ChangelogUtils;
import org.apache.doris.common.util.Util;

import java.util.Objects;
import java.util.Optional;

/**
 * Maps runtime guard failures back to stable IVM failure reasons.
 */
public final class IvmFailureClassifier {
    public static final String MIN_MAX_BOUNDARY_MSG_PREFIX = "IVM fallback: min/max boundary hit";
    public static final String NEGATIVE_AGGREGATE_COUNT_MSG_PREFIX = "IVM fallback: negative aggregate count: ";
    public static final String BITMAP_AGG_DELETE_MSG_PREFIX =
            "IVM: deleted row affects BITMAP aggregate, requires COMPLETE";
    public static final String NON_DETERMINISTIC_ROW_ID_MSG_PREFIX =
            "IVM fallback: delete on non-deterministic row_id";
    public static final String MV_PARTITION_NOT_FOUND_MSG = "no partition for this tuple";
    public static final String PLAN_SIGNATURE_MISMATCH_MSG_PREFIX = "IVM layout signature mismatch for mv=";
    public static final String POLICY_SIGNATURE_MISMATCH_MSG_PREFIX =
            "Owner data policy changed during refresh for MV ";

    private IvmFailureClassifier() {
    }

    public static Optional<IvmFailureReason> classifyExecutionFailure(Throwable throwable) {
        Throwable cur = throwable;
        while (cur != null) {
            if (cur instanceof IvmException) {
                return Optional.of(((IvmException) cur).getFailureReason());
            }
            cur = cur.getCause();
        }
        return classifyExecutionFailure(Util.getRootCauseMessage(throwable));
    }

    public static Optional<IvmFailureReason> classifyExecutionFailure(String detail) {
        Objects.requireNonNull(detail, "detail can not be null");
        if (detail.contains(PLAN_SIGNATURE_MISMATCH_MSG_PREFIX)) {
            return Optional.of(IvmFailureReason.PLAN_SIGNATURE_MISMATCH);
        }
        if (detail.contains(POLICY_SIGNATURE_MISMATCH_MSG_PREFIX)) {
            return Optional.of(IvmFailureReason.POLICY_SIGNATURE_MISMATCH);
        }
        if (detail.contains(MIN_MAX_BOUNDARY_MSG_PREFIX)) {
            return Optional.of(IvmFailureReason.MIN_MAX_BOUNDARY_HIT);
        }
        if (detail.contains(NEGATIVE_AGGREGATE_COUNT_MSG_PREFIX)) {
            return Optional.of(IvmFailureReason.NEGATIVE_AGGREGATE_COUNT);
        }
        if (detail.contains(BITMAP_AGG_DELETE_MSG_PREFIX)) {
            return Optional.of(IvmFailureReason.BITMAP_AGG_DELETE);
        }
        if (detail.contains(NON_DETERMINISTIC_ROW_ID_MSG_PREFIX)) {
            return Optional.of(IvmFailureReason.NON_DETERMINISTIC_ROW_ID);
        }
        if (detail.contains(MV_PARTITION_NOT_FOUND_MSG)) {
            return Optional.of(IvmFailureReason.MV_PARTITION_NOT_FOUND);
        }
        // Planning a MIN_DELTA read refuses an offset that changelog.ttl_seconds has expired: the changelog
        // the stream has to read from is gone, so no delta can catch the MV up.
        if (detail.contains(ChangelogUtils.CHANGELOG_OFFSET_EXPIRED)) {
            return Optional.of(IvmFailureReason.CHANGELOG_BROKEN);
        }
        return Optional.empty();
    }
}
