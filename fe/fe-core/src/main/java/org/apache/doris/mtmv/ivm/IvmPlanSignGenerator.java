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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.mtmv.ivm.IvmPlanSignCanonicalExpr.Node;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableSink;

import com.google.common.annotations.VisibleForTesting;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Builds the stable IVM maintenance-layout signature from a normalized {@link LogicalOlapTableSink}.
 *
 * <p>Instead of serializing intermediate plan operators (such as {@code PROJECT}, {@code FILTER},
 * {@code JOIN}, {@code AGG}, {@code REPEAT}, or {@code SCAN}), the signature records only:
 * <ul>
 *   <li>{@code TABLE_SINK}: ordered target table column names and types (plus {@code EXTRA_OUTPUTS}
 *       if the normalized plan emits trailing columns beyond the target schema).</li>
 *   <li>{@code ROW_ID_HASH_DEF}: live definition derived from {@link IvmUtil#buildRowIdHash}
 *       whenever any traced key expression uses {@code RowIdHash}.</li>
 *   <li>{@code UNIQUE_KEYS}: every target-table {@code UNIQUE KEY} column (including
 *       {@code __DORIS_IVM_ROW_ID_COL__}, visible keys, and {@code ivm_use_full_keys} hidden keys)
 *       traced through plan scopes down to base table scan columns and literals.</li>
 * </ul>
 */
public class IvmPlanSignGenerator {

    @VisibleForTesting
    public static final String DEBUG_POINT_SIGNATURE_SALT =
            "IvmPlanSignatureGenerator.generate.signature_salt";

    public IvmPlanSignGenerator() {
    }

    public IvmPlanSignature generate(Plan normalizedPlan) {
        if (!(normalizedPlan instanceof LogicalOlapTableSink)) {
            throw new IllegalStateException("IVM layout signature requires a LogicalOlapTableSink root, but found "
                    + (normalizedPlan == null ? "null" : normalizedPlan.getClass().getSimpleName()));
        }
        return generate((LogicalOlapTableSink<?>) normalizedPlan);
    }

    public IvmPlanSignature generate(LogicalOlapTableSink<?> sink) {
        IvmPlanSignLineageResolver resolver = new IvmPlanSignLineageResolver();
        OlapTable targetTable = sink.getTargetTable();
        Set<String> keyColumnNames = collectKeyColumnNames(targetTable);

        List<Slot> targetTableSlots = sink.getTargetTableSlots();
        List<Slot> sinkOutputs = sink.getOutput();
        if (sinkOutputs.size() < targetTableSlots.size()) {
            throw new IllegalStateException("IVM layout signature expects sink outputs (" + sinkOutputs.size()
                    + ") to cover target table slots (" + targetTableSlots.size() + ")");
        }

        List<SinkColumn> tableSinkColumns = new ArrayList<>(targetTableSlots.size());
        List<KeyBinding> keysToTrace = new ArrayList<>();
        boolean foundRowIdKey = false;
        for (int i = 0; i < targetTableSlots.size(); i++) {
            Slot targetSlot = targetTableSlots.get(i);
            // __DORIS_ROW_STORE_COL__ is a physical row-store encoding column added when row storage
            // is enabled (at create time or by ALTER TABLE ... SET ('store_row_column' = 'true'));
            // it does not affect IVM key layout or incremental maintenance semantics.
            if (Column.ROW_STORE_COL.equalsIgnoreCase(targetSlot.getName())) {
                continue;
            }
            tableSinkColumns.add(new SinkColumn(targetSlot.getName(), targetSlot.getDataType().toSql()));
            if (keyColumnNames.contains(targetSlot.getName())) {
                keysToTrace.add(new KeyBinding(targetSlot.getName(), sinkOutputs.get(i)));
                if (Column.IVM_ROW_ID_COL.equalsIgnoreCase(targetSlot.getName())) {
                    foundRowIdKey = true;
                }
            }
        }
        if (!foundRowIdKey) {
            throw new IllegalStateException("IVM layout signature requires " + Column.IVM_ROW_ID_COL
                    + " to be a target table key column, targetTable=" + targetTable.getName());
        }

        List<String> extraOutputs = null;
        if (sinkOutputs.size() > targetTableSlots.size()) {
            extraOutputs = new ArrayList<>(sinkOutputs.size() - targetTableSlots.size());
            for (int i = targetTableSlots.size(); i < sinkOutputs.size(); i++) {
                extraOutputs.add(sinkOutputs.get(i).getName());
            }
        }

        List<ResolvedKey> resolvedKeys = new ArrayList<>(keysToTrace.size());
        for (KeyBinding binding : keysToTrace) {
            Node exprNode = resolver.resolveSlot(sink.child(), binding.sinkOutputSlot);
            resolvedKeys.add(new ResolvedKey(binding.columnName, exprNode));
        }

        StringBuilder canonicalBuilder = new StringBuilder();
        canonicalBuilder.append("TABLE_SINK:");
        for (SinkColumn column : tableSinkColumns) {
            canonicalBuilder.append('\n');
            IvmPlanSignCanonicalExpr.appendIndent(canonicalBuilder, 1);
            IvmPlanSignCanonicalExpr.appendEscaped(canonicalBuilder, column.name);
            canonicalBuilder.append(": ");
            IvmPlanSignCanonicalExpr.appendEscaped(canonicalBuilder, column.type);
        }

        if (extraOutputs != null) {
            canonicalBuilder.append("\nEXTRA_OUTPUTS:");
            for (String extraOutput : extraOutputs) {
                canonicalBuilder.append('\n');
                IvmPlanSignCanonicalExpr.appendIndent(canonicalBuilder, 1);
                IvmPlanSignCanonicalExpr.appendEscaped(canonicalBuilder, extraOutput);
            }
        }

        if (resolver.usedRowIdHash()) {
            canonicalBuilder.append("\nROW_ID_HASH_DEF:\n");
            IvmPlanSignCanonicalExpr.appendIndent(canonicalBuilder, 1);
            Node defNode = resolver.buildRowIdHashDef();
            defNode.encodeTo(canonicalBuilder, Collections.emptyMap(), false, 1);
        }

        Map<Node, String> sharedIds = assignSharedSubExpressionIds(resolvedKeys);
        if (!sharedIds.isEmpty()) {
            canonicalBuilder.append("\nSHARED:");
            for (Map.Entry<Node, String> entry : sharedIds.entrySet()) {
                canonicalBuilder.append('\n');
                IvmPlanSignCanonicalExpr.appendIndent(canonicalBuilder, 1);
                canonicalBuilder.append(entry.getValue()).append(" = ");
                entry.getKey().encodeTo(canonicalBuilder, sharedIds, true, 1);
            }
        }

        canonicalBuilder.append("\nUNIQUE_KEYS:");
        for (ResolvedKey resolvedKey : resolvedKeys) {
            canonicalBuilder.append('\n');
            IvmPlanSignCanonicalExpr.appendIndent(canonicalBuilder, 1);
            IvmPlanSignCanonicalExpr.appendEscaped(canonicalBuilder, resolvedKey.columnName);
            canonicalBuilder.append(" = ");
            resolvedKey.exprNode.encodeTo(canonicalBuilder, sharedIds, false, 1);
        }

        String canonical = canonicalBuilder.toString();
        // Test hook for simulating analyzed-plan layout drift without rebuilding a separate plan.
        String debugSalt = DebugPointUtil.getDebugParamOrDefault(DEBUG_POINT_SIGNATURE_SALT, "");
        if (!debugSalt.isEmpty()) {
            canonical = canonical + "\nDEBUG_SIGNATURE_SALT=" + debugSalt;
        }
        return new IvmPlanSignature(canonical, sha256(canonical), sink.treeString());
    }

    @VisibleForTesting
    String canonicalExpression(Expression expression) {
        IvmPlanSignLineageResolver resolver = new IvmPlanSignLineageResolver();
        Node node = resolver.resolveExpr(null, expression);
        return node.encoded();
    }

    private static Set<String> collectKeyColumnNames(OlapTable targetTable) {
        Set<String> keyColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
        for (Column column : targetTable.getBaseSchema(true)) {
            if (column.isKey()) {
                keyColumns.add(column.getName());
            }
        }
        return keyColumns;
    }

    /**
     * Assigns deterministic {@code $0, $1, ...} identifiers to non-leaf interned expression nodes
     * referenced more than once across the resolved key DAG, preventing exponential string blowup
     * on pathological shared-expression queries while keeping normal queries completely inlined.
     */
    private static Map<Node, String> assignSharedSubExpressionIds(List<ResolvedKey> resolvedKeys) {
        IdentityHashMap<Node, Integer> refCounts = new IdentityHashMap<>();
        for (ResolvedKey key : resolvedKeys) {
            countNodeRefs(key.exprNode, refCounts);
        }
        Map<Node, String> sharedIds = new LinkedHashMap<>();
        IdentityHashMap<Node, Boolean> visited = new IdentityHashMap<>();
        for (ResolvedKey key : resolvedKeys) {
            collectSharedNodesPostOrder(key.exprNode, refCounts, visited, sharedIds);
        }
        return sharedIds;
    }

    private static void countNodeRefs(Node node, IdentityHashMap<Node, Integer> refCounts) {
        Integer prev = refCounts.get(node);
        if (prev != null) {
            refCounts.put(node, prev + 1);
            return;
        }
        refCounts.put(node, 1);
        node.forEachChildNode(child -> countNodeRefs(child, refCounts));
    }

    private static void collectSharedNodesPostOrder(Node node,
            IdentityHashMap<Node, Integer> refCounts,
            IdentityHashMap<Node, Boolean> visited,
            Map<Node, String> sharedIds) {
        if (visited.putIfAbsent(node, Boolean.TRUE) != null) {
            return;
        }
        node.forEachChildNode(child -> collectSharedNodesPostOrder(child, refCounts, visited, sharedIds));
        if (!node.isLeafExpr() && refCounts.getOrDefault(node, 0) >= 2) {
            sharedIds.put(node, "$" + sharedIds.size());
        }
    }

    private static String sha256(String canonical) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(canonical.getBytes(StandardCharsets.UTF_8));
            StringBuilder builder = new StringBuilder(hash.length * 2);
            for (byte b : hash) {
                builder.append(String.format("%02x", b));
            }
            return builder.toString();
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 digest is unavailable", e);
        }
    }

    private static final class SinkColumn {
        private final String name;
        private final String type;

        private SinkColumn(String name, String type) {
            this.name = name;
            this.type = type;
        }
    }

    private static final class KeyBinding {
        private final String columnName;
        private final Slot sinkOutputSlot;

        private KeyBinding(String columnName, Slot sinkOutputSlot) {
            this.columnName = columnName;
            this.sinkOutputSlot = sinkOutputSlot;
        }
    }

    private static final class ResolvedKey {
        private final String columnName;
        private final Node exprNode;

        private ResolvedKey(String columnName, Node exprNode) {
            this.columnName = columnName;
            this.exprNode = exprNode;
        }
    }
}
