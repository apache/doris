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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.MTMV;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.mtmv.MTMVPartitionUtil;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.mtmv.MTMVPropertyUtil;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * rename
 */
public class AlterMTMVPropertyInfo extends AlterMTMVInfo {
    /**
     * Properties that settle something an MV cannot change afterwards -- which model it is built on, and
     * which columns its unique keys cover -- so ALTER reports them instead of quietly applying something
     * the next refresh would contradict.
     */
    private static final List<String> FIXED_AT_CREATION_PROPERTIES = ImmutableList.of(
            PropertyAnalyzer.PROPERTIES_IVM_USE_FULL_KEYS,
            PropertyAnalyzer.PROPERTIES_IVM_FORCE_MOW);

    private final Map<String, String> properties;

    /**
     * constructor for alter MTMV
     */
    public AlterMTMVPropertyInfo(TableNameInfo mvName, Map<String, String> properties) {
        super(mvName);
        this.properties = Objects.requireNonNull(properties, "require properties object");
    }

    public void analyze(ConnectContext ctx) throws AnalysisException {
        super.analyze(ctx);
        analyzeProperties();
        validateIncrementalExcludedTriggerTablesCompat(ctx);
    }

    @Override
    public void run() throws UserException {
        Env.getCurrentEnv().alterMTMVProperty(this);
    }

    private void analyzeProperties() {
        for (String fixedAtCreation : FIXED_AT_CREATION_PROPERTIES) {
            if (properties.containsKey(fixedAtCreation)) {
                throw new AnalysisException("Property '" + fixedAtCreation
                        + "' cannot be altered. It is fixed at creation time.");
            }
        }
        PropertyAnalyzer.rejectVariantEscapeDotsInKeysAlter(properties);
        boolean changesComputeGroup = properties.containsKey(PropertyAnalyzer.PROPERTIES_COMPUTE_GROUP);
        boolean changesWorkloadGroup = properties.containsKey(PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP);
        boolean changesRefreshHints = properties.containsKey(PropertyAnalyzer.PROPERTIES_REFRESH_HINTS);
        for (String key : properties.keySet()) {
            if (PropertyAnalyzer.PROPERTIES_COMPUTE_GROUP.equals(key)
                    || PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP.equals(key)
                    || PropertyAnalyzer.PROPERTIES_REFRESH_HINTS.equals(key)) {
                continue;
            }
            MTMVPropertyUtil.analyzeProperty(key, properties.get(key));
        }
        if (changesComputeGroup || changesWorkloadGroup || changesRefreshHints) {
            validateResourcePropertiesForOwner(changesComputeGroup, changesWorkloadGroup, changesRefreshHints);
        }
        validateIvmOnlyProperties();
    }

    private void validateResourcePropertiesForOwner(
            boolean changesComputeGroup, boolean changesWorkloadGroup, boolean changesRefreshHints) {
        MTMV mtmv;
        try {
            mtmv = (MTMV) Env.getCurrentInternalCatalog()
                    .getDbOrDdlException(getMvName().getDb())
                    .getTableOrMetaException(getMvName().getTbl(), TableIf.TableType.MATERIALIZED_VIEW);
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e);
        }
        // Capture owner and resource properties under one readMvLock so concurrent ALTERs cannot
        // produce a torn (compute_group, workload_group, refresh_hints) combination.
        MTMV.ResourceBinding snapshot = mtmv.readResourceBinding();
        String effectiveCg = properties.containsKey(PropertyAnalyzer.PROPERTIES_COMPUTE_GROUP)
                ? properties.get(PropertyAnalyzer.PROPERTIES_COMPUTE_GROUP)
                : snapshot.getComputeGroup();
        String effectiveWg = properties.containsKey(PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP)
                ? properties.get(PropertyAnalyzer.PROPERTIES_WORKLOAD_GROUP)
                : snapshot.getWorkloadGroup();
        String effectiveRefreshHints = properties.containsKey(PropertyAnalyzer.PROPERTIES_REFRESH_HINTS)
                ? properties.get(PropertyAnalyzer.PROPERTIES_REFRESH_HINTS)
                : snapshot.getRefreshHints();
        MTMVPropertyUtil.validateResourceBindingForOwner(
                snapshot.getOwner(), effectiveCg, effectiveWg, effectiveRefreshHints,
                changesComputeGroup, changesWorkloadGroup, changesRefreshHints);
    }

    private void validateIvmOnlyProperties() {
        boolean changesWindowLimit = properties.containsKey(
                PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT);
        boolean changesMinMaxTopK = properties.containsKey(PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK);
        if (!changesWindowLimit && !changesMinMaxTopK) {
            return;
        }
        MTMV mtmv;
        try {
            mtmv = (MTMV) Env.getCurrentInternalCatalog()
                    .getDbOrDdlException(getMvName().getDb())
                    .getTableOrMetaException(getMvName().getTbl(), TableIf.TableType.MATERIALIZED_VIEW);
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e);
        }
        if (!mtmv.isIvm()) {
            String property = changesMinMaxTopK
                    ? PropertyAnalyzer.PROPERTIES_IVM_MINMAX_TOPK
                    : PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT;
            throw new AnalysisException("Property '" + property
                    + "' can only be set on IVM materialized views (REFRESH INCREMENTAL)");
        }
        if (!changesWindowLimit) {
            return;
        }
        MTMVRelation relation = mtmv.getRelation();
        if (relation == null || relation.getBaseTables() == null) {
            return;
        }
        Set<TableNameInfo> baseTableNames = relation.getBaseTables().stream()
                .map(baseTableInfo -> new TableNameInfo(baseTableInfo.getCtlName(),
                        baseTableInfo.getDbName(), baseTableInfo.getTableName()))
                .collect(Collectors.toSet());
        Map<TableNameInfo, Integer> windowLimits = MTMVPropertyUtil.getIvmPartitionWindowLimit(properties);
        for (TableNameInfo configured : windowLimits.keySet()) {
            boolean matched = baseTableNames.stream()
                    .anyMatch(baseTableName -> MTMVPartitionUtil.isTableNamelike(configured, baseTableName));
            if (!matched) {
                throw new AnalysisException("valid " + PropertyAnalyzer.PROPERTIES_IVM_PARTITION_WINDOW_LIMIT
                        + ": table '" + configured.getTbl() + "' is not a base table of the materialized view");
            }
        }
        for (TableNameInfo baseTableName : baseTableNames) {
            MTMVPropertyUtil.getPartitionWindowLimit(windowLimits, baseTableName);
        }
    }

    private void validateIncrementalExcludedTriggerTablesCompat(ConnectContext ctx) {
        if (!properties.containsKey(PropertyAnalyzer.PROPERTIES_EXCLUDED_TRIGGER_TABLES)) {
            return;
        }
        try {
            MTMV mtmv = (MTMV) Env.getCurrentInternalCatalog()
                    .getDbOrDdlException(getMvName().getDb())
                    .getTableOrMetaException(getMvName().getTbl(), TableIf.TableType.MATERIALIZED_VIEW);
            if (!mtmv.isIvm()) {
                return;
            }
            Map<String, String> mergedMvProps = Maps.newHashMap(mtmv.getMvProperties());
            mergedMvProps.putAll(properties);
            MTMVPlanUtil.validateAlterExcludedTriggerTables(mtmv, mergedMvProps, ctx);
        } catch (AnalysisException e) {
            throw e;
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e);
        }
    }

    public Map<String, String> getProperties() {
        return properties;
    }
}
