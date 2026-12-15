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

package org.apache.doris.mtmv;

import org.apache.doris.authorization.RowFilterMergeType;
import org.apache.doris.authorization.RowFilterSpec;
import org.apache.doris.catalog.TableIf;

import org.apache.commons.codec.digest.DigestUtils;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * Captures the canonical row-filter and column-mask policies applied while analyzing an MTMV query,
 * producing a deterministic signature (kept human-readable when short and SHA-256 hashed when long)
 * together with the base-table columns referenced by those policies.
 */
public class MTMVPolicySignature {
    public static final String MIXED_SIGNATURE = "MIXED";
    static final int MAX_RAW_SIGNATURE_LENGTH = 256;

    private final Map<String, TablePolicyRecord> tablePolicies = new TreeMap<>();
    private final Map<BaseTableInfo, Set<String>> referencedColumns = new LinkedHashMap<>();

    private static final class TablePolicyRecord {
        private final TreeSet<String> rowFilters = new TreeSet<>();
        private final TreeMap<String, String> columnMasks = new TreeMap<>();

        private String format() {
            StringBuilder sb = new StringBuilder();
            for (String filter : rowFilters) {
                if (sb.length() > 0) {
                    sb.append(';');
                }
                sb.append(filter);
            }
            for (Map.Entry<String, String> mask : columnMasks.entrySet()) {
                if (sb.length() > 0) {
                    sb.append(';');
                }
                sb.append("M:").append(mask.getKey()).append('=').append(mask.getValue());
            }
            return sb.toString();
        }
    }

    public void recordTablePolicy(TableIf table, String ctlName, String dbName, String tableName,
            List<RowFilterSpec> rowPolicies, Map<String, String> columnMasks,
            Set<String> policyReferencedColumns) {
        boolean hasRows = !CollectionUtils.isEmpty(rowPolicies);
        boolean hasMasks = columnMasks != null && !columnMasks.isEmpty();
        if (!hasRows && !hasMasks) {
            return;
        }
        String tableKey = "`" + ctlName + "`.`" + dbName + "`.`" + tableName + "`";
        TablePolicyRecord record = tablePolicies.computeIfAbsent(tableKey, k -> new TablePolicyRecord());
        if (hasRows) {
            for (RowFilterSpec spec : rowPolicies) {
                String prefix = spec.getMergeType() == RowFilterMergeType.PERMISSIVE ? "P:" : "R:";
                record.rowFilters.add(prefix + spec.getFilterSql());
            }
        }
        if (hasMasks) {
            for (Map.Entry<String, String> entry : columnMasks.entrySet()) {
                record.columnMasks.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
            }
        }
        if (table != null && table.getDatabase() != null && table.getDatabase().getCatalog() != null
                && !CollectionUtils.isEmpty(policyReferencedColumns)) {
            BaseTableInfo tableInfo = new BaseTableInfo(table);
            Set<String> cols = referencedColumns.computeIfAbsent(tableInfo, k -> new LinkedHashSet<>());
            for (String col : policyReferencedColumns) {
                if (col != null && !col.isEmpty()) {
                    cols.add(col.toLowerCase(Locale.ROOT));
                }
            }
        }
    }

    public boolean isEmpty() {
        return tablePolicies.isEmpty();
    }

    public String toSignature() {
        if (tablePolicies.isEmpty()) {
            return "";
        }
        StringBuilder raw = new StringBuilder();
        for (Map.Entry<String, TablePolicyRecord> entry : tablePolicies.entrySet()) {
            if (raw.length() > 0) {
                raw.append('|');
            }
            raw.append(entry.getKey()).append('[').append(entry.getValue().format()).append(']');
        }
        String rawText = raw.toString();
        if (rawText.length() <= MAX_RAW_SIGNATURE_LENGTH) {
            return "v1:" + rawText;
        }
        return "sha256:" + DigestUtils.sha256Hex(rawText);
    }

    public Map<BaseTableInfo, Set<String>> getReferencedColumns() {
        if (referencedColumns.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<BaseTableInfo, Set<String>> copy = new LinkedHashMap<>();
        for (Map.Entry<BaseTableInfo, Set<String>> entry : referencedColumns.entrySet()) {
            copy.put(entry.getKey(), new LinkedHashSet<>(entry.getValue()));
        }
        return copy;
    }

    public static String normalizeSignature(String signature) {
        return signature == null ? "" : signature;
    }

    public static boolean isMixed(String signature) {
        return MIXED_SIGNATURE.equals(signature);
    }
}
