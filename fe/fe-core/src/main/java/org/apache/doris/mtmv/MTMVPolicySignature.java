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
import org.apache.doris.catalog.OlapTable;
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
 * producing an unambiguous length-delimited signature (kept human-readable when short and SHA-256
 * hashed when long) together with the base-table columns and schema versions referenced by those policies.
 */
public class MTMVPolicySignature {
    public static final String MIXED_SIGNATURE = "MIXED";
    public static final String NON_REUSABLE_SIGNATURE = "NON_REUSABLE";
    static final int MAX_RAW_SIGNATURE_LENGTH = 256;

    private final Map<TableKey, TablePolicyRecord> tablePolicies = new TreeMap<>();
    private final Map<BaseTableInfo, Set<String>> referencedColumns = new LinkedHashMap<>();
    private final Map<BaseTableInfo, Long> tableSchemaVersions = new LinkedHashMap<>();
    private boolean inconsistent = false;
    private boolean nonReusable = false;

    private static final class TableKey implements Comparable<TableKey> {
        private final String ctlName;
        private final String dbName;
        private final String tableName;

        private TableKey(String ctlName, String dbName, String tableName) {
            this.ctlName = ctlName == null ? "" : ctlName;
            this.dbName = dbName == null ? "" : dbName;
            this.tableName = tableName == null ? "" : tableName;
        }

        @Override
        public int compareTo(TableKey o) {
            int c = ctlName.compareTo(o.ctlName);
            if (c != 0) {
                return c;
            }
            c = dbName.compareTo(o.dbName);
            if (c != 0) {
                return c;
            }
            return tableName.compareTo(o.tableName);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TableKey)) {
                return false;
            }
            TableKey that = (TableKey) o;
            return ctlName.equals(that.ctlName) && dbName.equals(that.dbName)
                    && tableName.equals(that.tableName);
        }

        @Override
        public int hashCode() {
            int result = ctlName.hashCode();
            result = 31 * result + dbName.hashCode();
            result = 31 * result + tableName.hashCode();
            return result;
        }
    }

    private static final class RowFilterKey implements Comparable<RowFilterKey> {
        private final String kind;
        private final String sql;

        private RowFilterKey(String kind, String sql) {
            this.kind = kind;
            this.sql = sql == null ? "" : sql;
        }

        @Override
        public int compareTo(RowFilterKey o) {
            int c = kind.compareTo(o.kind);
            return c != 0 ? c : sql.compareTo(o.sql);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof RowFilterKey)) {
                return false;
            }
            RowFilterKey that = (RowFilterKey) o;
            return kind.equals(that.kind) && sql.equals(that.sql);
        }

        @Override
        public int hashCode() {
            return 31 * kind.hashCode() + sql.hashCode();
        }
    }

    private static final class TablePolicyRecord {
        private final TreeSet<RowFilterKey> rowFilters = new TreeSet<>();
        private final TreeMap<String, String> columnMasks = new TreeMap<>();

        private boolean isEmpty() {
            return rowFilters.isEmpty() && columnMasks.isEmpty();
        }

        private void appendEncoded(StringBuilder sb) {
            sb.append("F").append(rowFilters.size()).append(':');
            for (RowFilterKey filter : rowFilters) {
                appendField(sb, filter.kind);
                appendField(sb, filter.sql);
            }
            sb.append("M").append(columnMasks.size()).append(':');
            for (Map.Entry<String, String> mask : columnMasks.entrySet()) {
                appendField(sb, mask.getKey());
                appendField(sb, mask.getValue());
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof TablePolicyRecord)) {
                return false;
            }
            TablePolicyRecord that = (TablePolicyRecord) o;
            return rowFilters.equals(that.rowFilters) && columnMasks.equals(that.columnMasks);
        }

        @Override
        public int hashCode() {
            return 31 * rowFilters.hashCode() + columnMasks.hashCode();
        }
    }

    private static void appendField(StringBuilder sb, String value) {
        String s = value == null ? "" : value;
        sb.append(s.length()).append(':').append(s).append(';');
    }

    public void recordTablePolicy(TableIf table, String ctlName, String dbName, String tableName,
            List<RowFilterSpec> rowPolicies, Map<String, String> columnMasks,
            Set<String> policyReferencedColumns) {
        boolean hasRows = !CollectionUtils.isEmpty(rowPolicies);
        boolean hasMasks = columnMasks != null && !columnMasks.isEmpty();
        TablePolicyRecord observed = new TablePolicyRecord();
        if (hasRows) {
            for (RowFilterSpec spec : rowPolicies) {
                String kind = spec.getMergeType() == RowFilterMergeType.PERMISSIVE ? "P" : "R";
                observed.rowFilters.add(new RowFilterKey(kind, spec.getFilterSql()));
            }
        }
        if (hasMasks) {
            for (Map.Entry<String, String> entry : columnMasks.entrySet()) {
                observed.columnMasks.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
            }
        }
        TableKey tableKey = new TableKey(ctlName, dbName, tableName);
        TablePolicyRecord existing = tablePolicies.get(tableKey);
        if (existing != null) {
            // Repeated scans of the same table (e.g. self-join) must observe identical policies;
            // if policies changed mid-analysis between scans, mark the observation MIXED.
            if (!existing.equals(observed)) {
                inconsistent = true;
            }
        } else {
            tablePolicies.put(tableKey, observed);
        }
        if ((hasRows || hasMasks) && table != null
                && table.getDatabase() != null && table.getDatabase().getCatalog() != null) {
            BaseTableInfo tableInfo = new BaseTableInfo(table);
            if (!CollectionUtils.isEmpty(policyReferencedColumns)) {
                Set<String> cols = referencedColumns.computeIfAbsent(tableInfo, k -> new LinkedHashSet<>());
                for (String col : policyReferencedColumns) {
                    if (col != null && !col.isEmpty()) {
                        cols.add(col.toLowerCase(Locale.ROOT));
                    }
                }
            }
            if (table instanceof OlapTable) {
                tableSchemaVersions.putIfAbsent(tableInfo, (long) ((OlapTable) table).getBaseSchemaVersion());
            }
        }
    }

    public void markNonReusable() {
        this.nonReusable = true;
    }

    public boolean isEmpty() {
        if (inconsistent || nonReusable) {
            return false;
        }
        for (TablePolicyRecord record : tablePolicies.values()) {
            if (!record.isEmpty()) {
                return false;
            }
        }
        return true;
    }

    public String toSignature() {
        if (inconsistent) {
            return MIXED_SIGNATURE;
        }
        if (nonReusable) {
            return NON_REUSABLE_SIGNATURE;
        }
        int nonEmptyCount = 0;
        for (TablePolicyRecord record : tablePolicies.values()) {
            if (!record.isEmpty()) {
                nonEmptyCount++;
            }
        }
        if (nonEmptyCount == 0) {
            return "";
        }
        StringBuilder raw = new StringBuilder();
        raw.append("T").append(nonEmptyCount).append(':');
        for (Map.Entry<TableKey, TablePolicyRecord> entry : tablePolicies.entrySet()) {
            if (entry.getValue().isEmpty()) {
                continue;
            }
            TableKey key = entry.getKey();
            appendField(raw, key.ctlName);
            appendField(raw, key.dbName);
            appendField(raw, key.tableName);
            entry.getValue().appendEncoded(raw);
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

    public Map<BaseTableInfo, Long> getTableSchemaVersions() {
        if (tableSchemaVersions.isEmpty()) {
            return Collections.emptyMap();
        }
        return new LinkedHashMap<>(tableSchemaVersions);
    }

    public static String normalizeSignature(String signature) {
        return signature == null ? "" : signature;
    }

    public static boolean isMixed(String signature) {
        return MIXED_SIGNATURE.equals(signature);
    }

    public static boolean isNonReusable(String signature) {
        return NON_REUSABLE_SIGNATURE.equals(signature);
    }

    public static boolean isRewriteDisallowed(String signature) {
        return isMixed(signature) || isNonReusable(signature);
    }
}
