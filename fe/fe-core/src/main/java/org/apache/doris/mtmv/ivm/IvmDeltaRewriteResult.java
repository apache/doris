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

import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Result of one delta rewrite visitor step.
 *
 * <p>{@code maxDeltaIndex} is rewrite metadata used to allocate outer-join synthetic-row
 * sequences. It is the maximum delta index among all child delta scans and is not an output slot.
 */
public class IvmDeltaRewriteResult {
    final Plan plan;
    final Slot dmlFactorSlot;
    final Slot sequenceSlot;
    final int maxDeltaIndex;
    /**
     * Hidden state columns whose value this sub-plan computes itself, so a project above it must
     * pass the slot through instead of recomputing the state (a derived state such as MIN/MAX's
     * bound is otherwise re-derived from the array and overwrites the merged value).
     */
    final Set<String> ownedHiddenStateNames;
    /**
     * Transient pass-through slots carrying the pre-delete {@code old_mv} column values for non-key
     * NOT NULL columns of a grouped aggregate MV. Consumed by {@code makeDeleteSignProject} to reuse
     * the existing MV row on emptied-group delete rows ({@code dml_factor < 0}) without relying on
     * pre-AdjustNullable slot nullability or type zero-value placeholders.
     */
    final Map<String, Slot> oldMvDeleteFallbackSlots;

    IvmDeltaRewriteResult(Plan plan, Slot dmlFactorSlot, Slot sequenceSlot, int maxDeltaIndex) {
        this(plan, dmlFactorSlot, sequenceSlot, maxDeltaIndex, ImmutableSet.of(), ImmutableMap.of());
    }

    IvmDeltaRewriteResult(Plan plan, Slot dmlFactorSlot, Slot sequenceSlot, int maxDeltaIndex,
            Set<String> ownedHiddenStateNames) {
        this(plan, dmlFactorSlot, sequenceSlot, maxDeltaIndex, ownedHiddenStateNames, ImmutableMap.of());
    }

    IvmDeltaRewriteResult(Plan plan, Slot dmlFactorSlot, Slot sequenceSlot, int maxDeltaIndex,
            Set<String> ownedHiddenStateNames, Map<String, Slot> oldMvDeleteFallbackSlots) {
        this.plan = Objects.requireNonNull(plan, "plan can not be null");
        this.dmlFactorSlot = Objects.requireNonNull(dmlFactorSlot, "dml factor slot can not be null");
        this.sequenceSlot = Objects.requireNonNull(sequenceSlot, "sequence slot can not be null");
        this.maxDeltaIndex = maxDeltaIndex;
        this.ownedHiddenStateNames = ImmutableSet.copyOf(ownedHiddenStateNames);
        this.oldMvDeleteFallbackSlots = ImmutableMap.copyOf(oldMvDeleteFallbackSlots);
    }
}
