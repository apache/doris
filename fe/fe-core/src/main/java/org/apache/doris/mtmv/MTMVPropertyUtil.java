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

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.ListPartitionInfo;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.RangePartitionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mtmv.ivm.IvmUtil;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.commands.info.CreateRoutineLoadInfo;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.resource.computegroup.ComputeGroupBindingUtil;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class MTMVPropertyUtil {
    /** The properties a partition_sync_limit window is built from; see MTMV#alterMvProperties. */
    private static final List<String> PARTITION_SYNC_WINDOW_KEYS = Lists.newArrayList(
            PropertyAnalyzer.PROPERTIES_PARTITION_SYNC_LIMIT,
            PropertyAnalyzer.PROPERTIES_PARTITION_TIME_UNIT,
            PropertyAnalyzer.PROPERTIES_PARTITION_DATE_FORMAT);

    public static final Set<String> MV_PROPERTY_KEYS = Sets.newHashSet(
            PropertyAnalyzer.PROPERTIES_GRACE_PERIOD,
            PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES,
            PropertyAnalyzer.ASYNC_MV_QUERY_REWRITE_CONSISTENCY_RELAXED_TABLES,
            PropertyAnalyzer.PROPERTIES_REFRESH_PARTITION_NUM,
            PropertyAnalyzer.PROPERTIES_REFRESH_HINTS,
            PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP,
            PropertyAnalyzer.PROPERTIES_COMPUTE_GROUP,
            PropertyAnalyzer.PROPERTIES_PARTITION_SYNC_LIMIT,
            PropertyAnalyzer.PROPERTIES_PARTITION_TIME_UNIT,
            PropertyAnalyzer.PROPERTIES_PARTITION_DATE_FORMAT,
            PropertyAnalyzer.PROPERTIES_ENABLE_NONDETERMINISTIC_FUNCTION,
            PropertyAnalyzer.PROPERTIES_USE_FOR_REWRITE,
            PropertyAnalyzer.PROPERTIES_IVM_USE_FULL_KEYS,
            PropertyAnalyzer.PROPERTIES_IVM_FORCE_MOW,
            PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT,
            PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK
    );

    public static void analyzeProperty(String key, String value) {
        switch (key) {
            case PropertyAnalyzer.PROPERTIES_GRACE_PERIOD:
                analyzeGracePeriod(value);
                break;
            case PropertyAnalyzer.PROPERTIES_REFRESH_PARTITION_NUM:
                analyzeRefreshPartitionNum(value);
                break;
            case PropertyAnalyzer.PROPERTIES_REFRESH_HINTS:
                analyzeRefreshHints(value);
                break;
            case PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES:
                analyzeExcludedTriggerTables(value);
                break;
            case PropertyAnalyzer.ASYNC_MV_QUERY_REWRITE_CONSISTENCY_RELAXED_TABLES:
                analyzeDataChangeStillRewrittenTables(value);
                break;
            case PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP:
                analyzeWorkloadGroup(value);
                break;
            case PropertyAnalyzer.PROPERTIES_COMPUTE_GROUP:
                analyzeComputeGroup(value);
                break;
            case PropertyAnalyzer.PROPERTIES_PARTITION_TIME_UNIT:
                analyzePartitionTimeUnit(value);
                break;
            case PropertyAnalyzer.PROPERTIES_PARTITION_DATE_FORMAT:
                analyzePartitionDateFormat(value);
                break;
            case PropertyAnalyzer.PROPERTIES_PARTITION_SYNC_LIMIT:
                analyzePartitionSyncLimit(value);
                break;
            case PropertyAnalyzer.PROPERTIES_ENABLE_NONDETERMINISTIC_FUNCTION:
                analyzeBooleanProperty(value, PropertyAnalyzer.PROPERTIES_ENABLE_NONDETERMINISTIC_FUNCTION);
                break;
            case PropertyAnalyzer.PROPERTIES_USE_FOR_REWRITE:
                analyzeBooleanProperty(value, PropertyAnalyzer.PROPERTIES_USE_FOR_REWRITE);
                break;
            case PropertyAnalyzer.PROPERTIES_IVM_USE_FULL_KEYS:
                analyzeBooleanProperty(value, PropertyAnalyzer.PROPERTIES_IVM_USE_FULL_KEYS);
                break;
            case PropertyAnalyzer.PROPERTIES_IVM_FORCE_MOW:
                analyzeBooleanProperty(value, PropertyAnalyzer.PROPERTIES_IVM_FORCE_MOW);
                break;
            case PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT:
                analyzePartitionWindowLimit(value);
                break;
            case PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK:
                analyzeMinMaxTopK(value);
                break;
            default:
                throw new AnalysisException("illegal key:" + key);

        }
    }

    private static void analyzePartitionSyncLimit(String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        try {
            Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new AnalysisException("valid partition_sync_limit: " + value);
        }
    }

    private static void analyzePartitionDateFormat(String value) {
        // do nothing
    }

    private static void analyzePartitionTimeUnit(String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        Optional<MTMVPartitionSyncTimeUnit> mtmvPartitionSyncTimeUnit = MTMVPartitionSyncTimeUnit
                .fromString(value);
        if (!mtmvPartitionSyncTimeUnit.isPresent()) {
            throw new AnalysisException("valid partition_sync_time_unit: " + value);
        }
    }

    private static void analyzeComputeGroup(String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        try {
            ComputeGroupBindingUtil.validateDeclaredComputeGroup(ConnectContext.get(), value);
        } catch (UserException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    private static void analyzeRefreshHints(String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        Map<String, String> parsedHints = MTMVRefreshHints.parse(value).getSessionVariables();
        ConnectContext callerCtx = ConnectContext.get();
        if (callerCtx != null) {
            MTMVPlanUtil.validateRefreshSessionVariables(callerCtx, parsedHints);
        } else {
            ConnectContext validationCtx = new ConnectContext();
            validationCtx.setSessionVariable(VariableMgr.newSessionVariable());
            MTMVPlanUtil.applyRefreshSessionVariables(validationCtx, null, parsedHints);
        }
    }

    public static void analyzeComputeGroup(UserIdentity owner, String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        try {
            ComputeGroupBindingUtil.validateDeclaredComputeGroup(owner, value);
        } catch (UserException e) {
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    private static void analyzeWorkloadGroup(String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        ConnectContext ctx = ConnectContext.get();
        if (!Env.getCurrentEnv().getAccessManager()
                .checkWorkloadGroupPriv(ctx, value, PrivPredicate.USAGE)) {
            String message = String
                    .format("Access denied; you need (at least one of) "
                                    + "the %s privilege(s) to use workload group '%s'.",
                            "USAGE/ADMIN", value);
            throw new AnalysisException(message);
        }
    }

    public static void analyzeWorkloadGroup(UserIdentity owner, String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        if (!Env.getCurrentEnv().getAccessManager()
                .checkWorkloadGroupPriv(owner, value, PrivPredicate.USAGE)) {
            String message = String
                    .format("Access denied; you need (at least one of) "
                                    + "the %s privilege(s) to use workload group '%s'.",
                            "USAGE/ADMIN", value);
            throw new AnalysisException(message);
        }
    }

    /**
     * Validates the resulting {@code (compute_group, workload_group, refresh_hints)} binding for
     * an MV owner during ALTER. Checks declared compute group, workload group, and privileged
     * {@code refresh_hints} overrides ({@code cloud_cluster}, {@code workload_group},
     * {@code default_ai_resource}) against {@code owner}, and in cloud mode cross-validates the
     * effective runtime {@code (compute_group, workload_group)} pair (with {@code refresh_hints}
     * taking precedence over MV-level properties).
     */
    public static void validateResourceBindingForOwner(UserIdentity owner, String effectiveComputeGroup,
            String effectiveWorkloadGroup, String effectiveRefreshHints,
            boolean validateComputeGroup, boolean validateWorkloadGroup, boolean validateRefreshHints) {
        // Install a clean owner-only ConnectContext so role resolution uses only the owner's durable
        // privileges (matching background refresh tasks, never caller session-only authenticated roles)
        // while keeping a valid thread-local context for downstream cloud compute-group diagnostics.
        ConnectContext prevCtx = ConnectContext.get();
        ConnectContext ownerCtx = new ConnectContext();
        ownerCtx.setEnv(Env.getCurrentEnv());
        UserIdentity effectiveOwner = owner != null ? owner : UserIdentity.ADMIN;
        ownerCtx.setCurrentUserIdentity(effectiveOwner);
        ownerCtx.setSessionVariable(VariableMgr.newSessionVariable());
        ownerCtx.setThreadLocalInfo();
        try {
            String runtimeComputeGroup = effectiveComputeGroup;
            String runtimeWorkloadGroup = effectiveWorkloadGroup;
            if (!StringUtils.isEmpty(effectiveRefreshHints)) {
                Map<String, String> parsedHints = MTMVRefreshHints.parse(effectiveRefreshHints).getSessionVariables();
                if (validateRefreshHints) {
                    MTMVPlanUtil.validateRefreshSessionVariables(ownerCtx, parsedHints);
                }
                ConnectContext hintCtx = new ConnectContext();
                hintCtx.setEnv(Env.getCurrentEnv());
                hintCtx.setCurrentUserIdentity(effectiveOwner);
                hintCtx.setSessionVariable(VariableMgr.newSessionVariable());
                MTMVPlanUtil.applyRefreshSessionVariables(hintCtx, null, parsedHints);
                if (hintCtx.isSessionVarOverridden(SessionVariable.CLOUD_CLUSTER)) {
                    runtimeComputeGroup = hintCtx.getSessionVariable().getCloudCluster();
                }
                if (hintCtx.isSessionVarOverridden(SessionVariable.WORKLOAD_VARIABLE)) {
                    runtimeWorkloadGroup = hintCtx.getSessionVariable().getWorkloadGroup();
                }
            }
            if (validateComputeGroup && !StringUtils.isEmpty(effectiveComputeGroup)) {
                analyzeComputeGroup(effectiveOwner, effectiveComputeGroup);
            }
            if (validateWorkloadGroup && !StringUtils.isEmpty(effectiveWorkloadGroup)) {
                analyzeWorkloadGroup(effectiveOwner, effectiveWorkloadGroup);
            }
            if (!StringUtils.isEmpty(runtimeWorkloadGroup)
                    && (!validateWorkloadGroup || !runtimeWorkloadGroup.equals(effectiveWorkloadGroup))) {
                analyzeWorkloadGroup(effectiveOwner, runtimeWorkloadGroup);
            }
            if (Config.isCloudMode() && !StringUtils.isEmpty(runtimeComputeGroup)
                    && !StringUtils.isEmpty(runtimeWorkloadGroup)) {
                try {
                    CreateRoutineLoadInfo.checkWorkloadGroup(
                            effectiveOwner, runtimeWorkloadGroup, runtimeComputeGroup);
                } catch (UserException e) {
                    throw new AnalysisException(e.getMessage(), e);
                }
            }
        } finally {
            if (prevCtx != null) {
                prevCtx.setThreadLocalInfo();
            } else {
                ConnectContext.remove();
            }
        }
    }

    private static void analyzeExcludedTriggerTables(String value) {
        // do nothing
    }

    private static void analyzePartitionWindowLimit(String value) {
        parsePartitionWindowLimit(value);
    }

    /**
     * Parse {@code "tbl:N,tbl2:M"} into table -> window partition count.
     * Only validates the value syntax; membership against MV base tables is
     * checked at create/alter time where the relation is known.
     *
     * <p>The window applies only to IVM incremental refresh: COMPLETE refresh always
     * covers the full table, so the window never reduces a full baseline.
     */
    public static Map<TableNameInfo, Integer> parsePartitionWindowLimit(String value) {
        Map<TableNameInfo, Integer> windowLimits = Maps.newHashMap();
        if (StringUtils.isEmpty(value)) {
            return windowLimits;
        }
        for (String entry : value.split(",")) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            int colon = trimmed.lastIndexOf(':');
            if (colon <= 0 || colon == trimmed.length() - 1) {
                throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                        + ": " + value + ", expected 'tableName:N' entries separated by ','");
            }
            String tableName = trimmed.substring(0, colon).trim();
            String limitStr = trimmed.substring(colon + 1).trim();
            int limit;
            try {
                limit = Integer.parseInt(limitStr);
            } catch (NumberFormatException e) {
                throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                        + ": " + value + ", invalid partition count '" + limitStr + "'");
            }
            if (limit <= 0) {
                throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                        + ": " + value + ", partition count must be positive");
            }
            TableNameInfo tableNameInfo;
            try {
                tableNameInfo = new TableNameInfo(tableName);
            } catch (IllegalArgumentException e) {
                // TableNameInfo rejects names like ".." with a raw IllegalArgumentException.
                throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                        + ": " + value + ", invalid table name '" + tableName + "'");
            }
            if (windowLimits.containsKey(tableNameInfo)) {
                throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                        + ": " + value + ", duplicated table '" + tableName + "'");
            }
            windowLimits.put(tableNameInfo, limit);
        }
        return windowLimits;
    }

    /**
     * Returns the configured window limit (last N partitions to refresh) per base table,
     * or an empty map when the property is not set.
     */
    public static Map<TableNameInfo, Integer> getIvmPartitionWindowLimit(Map<String, String> mvProperties) {
        if (mvProperties == null || !mvProperties.containsKey(
                PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT)) {
            return Maps.newHashMap();
        }
        return parsePartitionWindowLimit(mvProperties.get(
                PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT));
    }

    /**
     * True when the MV keeps only a recent slice of each base table's partitions. This is the only
     * property that can leave the MV without a partition the base table still has, so it is also
     * the only case where the incremental delta has to be told which base partitions it may read.
     */
    public static boolean hasPartitionSyncLimit(Map<String, String> mvProperties) {
        if (mvProperties == null) {
            return false;
        }
        String value = mvProperties.get(PropertyAnalyzer.PROPERTIES_PARTITION_SYNC_LIMIT);
        return !StringUtils.isEmpty(value) && Integer.parseInt(value) > 0;
    }

    /** Whether the given (altered) properties touch the partition_sync_limit window. */
    public static boolean containsPartitionSyncWindow(Map<String, String> properties) {
        for (String property : PARTITION_SYNC_WINDOW_KEYS) {
            if (properties.containsKey(property)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether the change from {@code oldWindowProperties} to {@code newWindowProperties} can bring base
     * partitions back into the window the MV maintains: a limit that is removed, or a wider one. Those
     * partitions' deltas were skipped while they were outside, so nothing incremental can repair them.
     *
     * <p>A window that starts applying is not such a change -- it only takes partitions out of what the MV
     * maintains, and partition sync drops those before the refresh plans -- and neither is a narrower one.
     * Windows in different units or date formats are not comparable without a clock, so a change to either
     * is treated as one that may widen.
     */
    public static boolean partitionSyncWindowWidens(Map<String, String> oldWindowProperties,
            Map<String, String> newWindowProperties) {
        MTMVPartitionSyncConfig oldWindow = MTMVRelatedPartitionDescSyncLimitGenerator
                .generateMTMVPartitionSyncConfigByProperties(oldWindowProperties);
        if (oldWindow.getSyncLimit() <= 0) {
            return false;
        }
        MTMVPartitionSyncConfig newWindow = MTMVRelatedPartitionDescSyncLimitGenerator
                .generateMTMVPartitionSyncConfigByProperties(newWindowProperties);
        if (newWindow.getSyncLimit() <= 0) {
            return true;
        }
        return !oldWindow.getTimeUnit().equals(newWindow.getTimeUnit())
                || !oldWindow.getDateFormat().equals(newWindow.getDateFormat())
                || newWindow.getSyncLimit() > oldWindow.getSyncLimit();
    }

    /**
     * The window the given properties describe, for comparing it across an ALTER. Only the properties the
     * window is built from are read, and the values are compared as they are stored: setting the same
     * window again changes nothing about which rows the MV owes and must not force a rebuild.
     */
    public static Map<String, String> partitionSyncWindowOf(Map<String, String> properties) {
        Map<String, String> res = Maps.newHashMap();
        for (String property : PARTITION_SYNC_WINDOW_KEYS) {
            res.put(property, properties.get(property));
        }
        return res;
    }

    /**
     * Look up the window limit configured for a base table, mirroring the
     * excluded_trigger_tables name-matching semantics (empty db/ctl wildcard).
     * Returns -1 when the table is not configured, meaning the full table.
     */
    public static int getPartitionWindowLimit(Map<TableNameInfo, Integer> windowLimits, TableNameInfo baseTableName) {
        int matchedLimit = -1;
        for (Map.Entry<TableNameInfo, Integer> entry : windowLimits.entrySet()) {
            if (MTMVPartitionUtil.isTableNamelike(entry.getKey(), baseTableName)) {
                if (matchedLimit != -1) {
                    throw new AnalysisException("valid "
                            + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                            + ": table '" + baseTableName.getTbl() + "' is configured more than once");
                }
                matchedLimit = entry.getValue();
            }
        }
        return matchedLimit;
    }

    /**
     * Partition ids of the configured window — the last N partitions ordered by
     * partition value (range upper bound / list value), matching the semantics of
     * {@code partition_sync_limit} and dynamic partition retention. Returns
     * {@code null} when the table is not configured or when the window covers all
     * current partitions — in both cases the caller keeps the full table semantics.
     * A non-partitioned table has a single default partition and returns {@code null}.
     */
    public static List<Long> getIvmPartitionWindowIds(OlapTable table, TableNameInfo tableName,
            Map<TableNameInfo, Integer> windowLimits) {
        int limit = getPartitionWindowLimit(windowLimits, tableName);
        if (limit <= 0) {
            return null;
        }
        PartitionInfo partitionInfo = table.getPartitionInfo();
        List<Map.Entry<Long, PartitionItem>> idToItems =
                new ArrayList<>(partitionInfo.getIdToItem(false).entrySet());
        Comparator<Map.Entry<Long, PartitionItem>> valueOrder;
        if (partitionInfo instanceof RangePartitionInfo) {
            // Range partition: order by the range upper bound (same as auto-partition retention).
            valueOrder = Comparator.comparing(
                    entry -> ((RangePartitionItem) entry.getValue()).getItems().upperEndpoint());
        } else if (partitionInfo instanceof ListPartitionInfo) {
            // List partition: order by the minimum list value; there is no time semantics.
            valueOrder = Comparator.comparing(entry -> Collections.min(
                    ((ListPartitionItem) entry.getValue()).getItems()));
        } else {
            // Non-partitioned (single default partition) table: the window covers the full table.
            return null;
        }
        idToItems.sort(valueOrder);
        if (idToItems.size() <= limit) {
            return null;
        }
        List<Long> windowPartitionIds = Lists.newArrayListWithCapacity(limit);
        for (int i = idToItems.size() - limit; i < idToItems.size(); i++) {
            windowPartitionIds.add(idToItems.get(i).getKey());
        }
        return windowPartitionIds;
    }

    public static Set<TableNameInfo> parseTableNameInfos(String value) {
        Set<TableNameInfo> tableNameInfos = Sets.newHashSet();
        if (StringUtils.isEmpty(value)) {
            return tableNameInfos;
        }
        for (String tableName : value.split(",")) {
            String trimmed = tableName.trim();
            if (!trimmed.isEmpty()) {
                tableNameInfos.add(new TableNameInfo(trimmed));
            }
        }
        return tableNameInfos;
    }

    private static void analyzeDataChangeStillRewrittenTables(String value) {
        // do nothing
    }

    private static void analyzeGracePeriod(String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        try {
            Long.parseLong(value);
        } catch (NumberFormatException e) {
            throw new AnalysisException("valid grace_period: " + value);
        }
    }

    private static void analyzeRefreshPartitionNum(String value) {
        if (StringUtils.isEmpty(value)) {
            return;
        }
        try {
            Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new AnalysisException("valid refresh_partition_num: " + value);
        }
    }

    private static void analyzeMinMaxTopK(String value) {
        if (StringUtils.isEmpty(value)) {
            throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK
                    + ": " + value + ", expected an integer");
        }
        long topK;
        try {
            topK = Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK
                    + ": " + value + ", expected an integer");
        }
        if (topK < 0 || topK > IvmUtil.MAX_IVM_MINMAX_TOP_K) {
            throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK
                    + ": " + value + ", expected 0 <= K <= " + IvmUtil.MAX_IVM_MINMAX_TOP_K);
        }
    }

    /**
     * The configured MIN/MAX top-K capacity, or empty when the property is not set.
     *
     * <p>An explicit 0 is meaningful (extreme-only mode) and is therefore not the same as an
     * absent property: the caller resolves the absent case from the plan shape at creation time.
     */
    public static Optional<Long> getIvmMinMaxTopK(Map<String, String> mvProperties) {
        if (mvProperties == null) {
            return Optional.empty();
        }
        String value = mvProperties.get(PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK);
        if (StringUtils.isEmpty(value)) {
            return Optional.empty();
        }
        long topK;
        try {
            topK = Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK
                    + ": " + value + ", expected an integer");
        }
        if (topK < 0 || topK > IvmUtil.MAX_IVM_MINMAX_TOP_K) {
            throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK
                    + ": " + value + ", expected 0 <= K <= " + IvmUtil.MAX_IVM_MINMAX_TOP_K);
        }
        return Optional.of(topK);
    }

    private static void analyzeBooleanProperty(String propertyValue, String propertyName) {
        if (StringUtils.isEmpty(propertyValue)) {
            return;
        }
        if (!"true".equalsIgnoreCase(propertyValue) && !"false".equalsIgnoreCase(propertyValue)) {
            throw new AnalysisException(String.format("valid property %s fail", propertyName));
        }
    }

    public static boolean isIvmUseFullKeys(Map<String, String> mvProperties) {
        return mvProperties != null && "true".equalsIgnoreCase(
                mvProperties.get(PropertyAnalyzer.PROPERTIES_IVM_USE_FULL_KEYS));
    }

    public static boolean isIvmForceMow(Map<String, String> mvProperties) {
        return mvProperties != null && "true".equalsIgnoreCase(
                mvProperties.get(PropertyAnalyzer.PROPERTIES_IVM_FORCE_MOW));
    }
}
