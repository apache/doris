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

package org.apache.doris.nereids.spm;

import org.apache.doris.nereids.analyzer.UnboundRelation;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalOlapScan;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/** Captures user-written INDEX selectors by relation occurrence before index selection rewrites run. */
public final class SPMIndexPins {
    private final Map<RelationId, Pin> pins = new HashMap<>();
    private final Map<RelationId, Long> sourceTables = new HashMap<>();
    private final Set<Long> pinnedTables = new HashSet<>();
    private final Set<RelationId> rendered = new HashSet<>();

    /** Capture the parsed selector and the under-lock binding of each scan. */
    public static SPMIndexPins capture(Plan source, Plan analyzed) {
        SPMIndexPins result = new SPMIndexPins();
        Map<RelationId, String> names = new HashMap<>();
        SPMPlanTreeSupport.<RuntimeException>walkPlans(source, node -> {
            if (node instanceof UnboundRelation) {
                UnboundRelation relation = (UnboundRelation) node;
                relation.getIndexName().ifPresent(name -> names.put(relation.getRelationId(), name));
            }
        });
        if (names.isEmpty()) {
            return result;
        }
        SPMPlanTreeSupport.<RuntimeException>walkPlans(analyzed, node -> {
            if (node instanceof LogicalOlapScan) {
                LogicalOlapScan scan = (LogicalOlapScan) node;
                RelationId id = scan.getRelationId();
                long tableId = scan.getTable().getId();
                result.sourceTables.put(id, tableId);
                String name = names.get(id);
                if (name != null) {
                    if (!scan.isIndexSelected()
                            || !name.equals(scan.getTable().getIndexNameById(scan.getSelectedIndexId()))) {
                        throw new UnsupportedOperationException("SPM cannot prove the bound INDEX selector");
                    }
                    result.pins.put(id, new Pin(tableId, scan.getSelectedIndexId(), name));
                    result.pinnedTables.add(tableId);
                } else if (scan.isIndexSelected()) {
                    throw new UnsupportedOperationException("SPM cannot trace the bound INDEX to its source");
                }
            }
        });
        if (!result.pins.keySet().equals(names.keySet())) {
            throw new UnsupportedOperationException("SPM cannot trace every explicit INDEX to an analyzed scan");
        }
        return result;
    }

    /** Reset the per-render occurrence check when a renderer is reused. */
    public void beginRender() {
        rendered.clear();
    }

    /** Return the source selector, never a rollup chosen by the optimizer. */
    public String nameOf(PhysicalOlapScan scan) {
        RelationId id = scan.getRelationId();
        long tableId = scan.getTable().getId();
        if (pinnedTables.contains(tableId) && !Long.valueOf(tableId).equals(sourceTables.get(id))) {
            // Inlining copies the scan with a fresh relation ID. A single source occurrence
            // identifies every copy unambiguously. Never guess between self-join inputs.
            id = uniqueSource(tableId);
        }
        Pin pin = pins.get(id);
        if (pin == null) {
            return null;
        }
        if (pin.tableId != tableId || pin.indexId != scan.getSelectedIndexId()) {
            throw new UnsupportedOperationException("SPM optimized scan no longer carries the source INDEX");
        }
        rendered.add(id);
        return pin.name;
    }

    private RelationId uniqueSource(long tableId) {
        RelationId source = null;
        for (Map.Entry<RelationId, Long> entry : sourceTables.entrySet()) {
            if (entry.getValue() == tableId) {
                if (source != null) {
                    throw new UnsupportedOperationException("SPM cannot trace an INDEX table's scan occurrence");
                }
                source = entry.getKey();
            }
        }
        return source;
    }

    /** Do not publish a frozen statement that lost a user selector. */
    public void verifyRendered() {
        if (!rendered.equals(pins.keySet())) {
            throw new UnsupportedOperationException("SPM frozen SQL lost a source INDEX occurrence");
        }
    }

    /** The immutable under-lock identity of a user-selected index. */
    private static class Pin {
        private final long tableId;
        private final long indexId;
        private final String name;

        private Pin(long tableId, long indexId, String name) {
            this.tableId = tableId;
            this.indexId = indexId;
            this.name = name;
        }
    }
}
