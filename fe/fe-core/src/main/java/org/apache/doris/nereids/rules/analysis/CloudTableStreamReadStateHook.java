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

package org.apache.doris.nereids.rules.analysis;

import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.stream.OlapTableStreamWrapper;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.rpc.CloudTableStreamReadStateHelper;
import org.apache.doris.common.Config;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.PlannerHook;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapTableStreamScan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.rpc.RpcException;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Resolves one read snapshot for every Cloud Table Stream relation after statement analysis.
 *
 * <p>Also serves as the public installation entry for statements that synthesize stream scans
 * outside relation binding (for example refresh flows that rewrite base-table scans into stream
 * scans after binding): call {@link #installReadStates(Plan)} once the final plan is ready.
 */
public class CloudTableStreamReadStateHook implements PlannerHook {
    public static final CloudTableStreamReadStateHook INSTANCE = new CloudTableStreamReadStateHook();

    private CloudTableStreamReadStateHook() {
    }

    @Override
    public void afterAnalyze(NereidsPlanner planner) {
        installReadStates(planner.getCascadesContext().getRewritePlan(),
                planner.getCascadesContext().getStatementContext());
    }

    /**
     * Installs one read snapshot for every Cloud Table Stream scan in the given plan.
     *
     * <p>Public so that statements generating stream scans outside relation binding can pin their
     * read states before extraction. No-op when the plan has no stream scans or when every scan
     * already carries installed states.
     */
    public static void installReadStates(Plan plan) {
        ConnectContext connectContext = ConnectContext.get();
        installReadStates(plan, connectContext == null ? null : connectContext.getStatementContext());
    }

    /**
     * Installs one aligned read snapshot for every Cloud Table Stream scan in the given plan,
     * pinning base partition versions in {@code statementContext}.
     */
    public static void installReadStates(Plan plan, StatementContext statementContext) {
        if (Config.isNotCloudMode()) {
            return;
        }
        List<LogicalOlapTableStreamScan> scans = new ArrayList<>();
        plan.collectToList(LogicalOlapTableStreamScan.class::isInstance).forEach(node ->
                scans.add((LogicalOlapTableStreamScan) node));
        if (scans.isEmpty()) {
            return;
        }

        boolean readStatesInstalled = scans.get(0).getTable().hasCloudReadStates();
        for (LogicalOlapTableStreamScan scan : scans) {
            OlapTableStreamWrapper wrapper = scan.getTable();
            Preconditions.checkState(wrapper.hasCloudReadStates() == readStatesInstalled,
                    "Cloud Table Stream read state must be installed once for all scans in one statement");
            if (readStatesInstalled) {
                Preconditions.checkState(wrapper.getCloudReadStates().keySet()
                                .containsAll(scan.getSelectedPartitionIds()),
                        "Installed Cloud Table Stream read state does not cover every selected partition");
            }
        }
        if (readStatesInstalled) {
            return;
        }

        Map<Cloud.TableStreamIdentityPB, Set<Long>> requestedPartitions = new LinkedHashMap<>();
        Map<Cloud.TableStreamIdentityPB, OlapTable> baseTablesByIdentity = new LinkedHashMap<>();
        Map<OlapTableStreamWrapper, Set<Long>> wrapperPartitions = new IdentityHashMap<>();
        for (LogicalOlapTableStreamScan scan : scans) {
            OlapTableStreamWrapper wrapper = scan.getTable();
            Set<Long> selectedWrapperPartitions =
                    wrapperPartitions.computeIfAbsent(wrapper, ignored -> new LinkedHashSet<>());
            if (scan.getSelectedPartitionIds().isEmpty()) {
                continue;
            }
            Cloud.TableStreamIdentityPB identity = wrapper.getCloudIdentity();
            requestedPartitions.computeIfAbsent(identity, ignored -> new LinkedHashSet<>())
                    .addAll(scan.getSelectedPartitionIds());
            baseTablesByIdentity.putIfAbsent(identity, wrapper.getBaseTable());
            selectedWrapperPartitions.addAll(scan.getSelectedPartitionIds());
        }

        if (requestedPartitions.isEmpty()) {
            scans.forEach(scan -> scan.getTable().installCloudReadStates(ImmutableMap.of()));
            return;
        }

        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> readStates =
                resolveReadStates(requestedPartitions, baseTablesByIdentity, statementContext);

        for (Map.Entry<OlapTableStreamWrapper, Set<Long>> wrapperEntry : wrapperPartitions.entrySet()) {
            OlapTableStreamWrapper wrapper = wrapperEntry.getKey();
            Map<Long, Cloud.TableStreamPartitionReadStatePB> bindingStates =
                    readStates.get(wrapper.getCloudIdentity());
            Preconditions.checkNotNull(bindingStates,
                    "Cloud Table Stream read state is missing for a requested binding");
            ImmutableMap.Builder<Long, Cloud.TableStreamPartitionReadStatePB> wrapperStates =
                    ImmutableMap.builderWithExpectedSize(wrapperEntry.getValue().size());
            for (long partitionId : wrapperEntry.getValue()) {
                wrapperStates.put(partitionId, bindingStates.get(partitionId));
            }
            wrapper.installCloudReadStates(wrapperStates.build());
        }
    }

    /**
     * Resolves and caches Cloud Table Stream read states aligned to the base tables' statement-pinned
     * partition visible versions.
     *
     * <p>Within a single statement, the base table's selected {@code visibleVersion} (respecting FE's
     * partition version cache) anchors the stream's upper bound {@code end_tso}: for every partition,
     * {@code end_tso} equals the {@code commit_tso} of that {@code visibleVersion}, and ordinary
     * {@code OlapScanNode}s in the same statement reuse the same pinned {@code visibleVersion}.
     */
    public static Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>>
            resolveReadStates(
                    Map<Cloud.TableStreamIdentityPB, Set<Long>> requestedPartitions,
                    Map<Cloud.TableStreamIdentityPB, OlapTable> baseTablesByIdentity,
                    StatementContext statementContext) {
        if (requestedPartitions.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Long, Pair<Long, Long>> pinnedVersions = statementContext != null
                ? statementContext.getCloudPartitionVersionSnapshots()
                : new HashMap<>();
        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> cachedReadStates =
                statementContext != null ? statementContext.getCloudTableStreamReadStates() : new HashMap<>();

        Map<Cloud.TableStreamIdentityPB, Set<Long>> missingStreamPartitions = new LinkedHashMap<>();
        for (Map.Entry<Cloud.TableStreamIdentityPB, Set<Long>> entry : requestedPartitions.entrySet()) {
            Map<Long, Cloud.TableStreamPartitionReadStatePB> existing = cachedReadStates.get(entry.getKey());
            for (Long partitionId : entry.getValue()) {
                if (existing == null || !existing.containsKey(partitionId)) {
                    missingStreamPartitions
                            .computeIfAbsent(entry.getKey(), ignored -> new LinkedHashSet<>())
                            .add(partitionId);
                }
            }
        }

        if (!missingStreamPartitions.isEmpty()) {
            // 1. Resolve and pin base partition (visibleVersion, commitTso) snapshots first.
            Map<Long, CloudPartition> unpinnedCloudPartitions = new LinkedHashMap<>();
            for (Map.Entry<Cloud.TableStreamIdentityPB, Set<Long>> entry : missingStreamPartitions.entrySet()) {
                OlapTable baseTable = baseTablesByIdentity.get(entry.getKey());
                if (baseTable == null) {
                    continue;
                }
                for (Long partitionId : entry.getValue()) {
                    if (pinnedVersions.containsKey(partitionId) || unpinnedCloudPartitions.containsKey(partitionId)) {
                        continue;
                    }
                    Partition partition = baseTable.getPartition(partitionId);
                    if (partition instanceof CloudPartition) {
                        unpinnedCloudPartitions.put(partitionId, (CloudPartition) partition);
                    }
                }
            }
            if (!unpinnedCloudPartitions.isEmpty()) {
                List<CloudPartition> partitionsToFetch = new ArrayList<>(unpinnedCloudPartitions.values());
                List<Pair<Long, Long>> resolvedVersions;
                try {
                    resolvedVersions = CloudPartition.getSnapshotVisibleVersionAndTso(partitionsToFetch, true);
                } catch (RpcException e) {
                    throw new AnalysisException(
                            "Failed to get base partition visible version for Cloud Table Stream: "
                                    + e.getMessage(), e);
                }
                for (int i = 0; i < partitionsToFetch.size(); i++) {
                    Pair<Long, Long> versionAndTso = resolvedVersions.get(i);
                    pinnedVersions.put(partitionsToFetch.get(i).getId(), versionAndTso);
                }
            }

            // 2. Fetch stream consumption offsets from Meta Service.
            Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> fetchedStates;
            try {
                fetchedStates = CloudTableStreamReadStateHelper.getReadStates(missingStreamPartitions);
            } catch (UserException e) {
                throw new AnalysisException(e.getMessage(), e);
            }

            // 3. If a stream's committed offset in MS is already ahead of FE's cached partition version
            //    (e.g. another FE wrote and consumed past this FE's stale cache), advance the statement's
            //    pinned snapshot for that partition to MS's state so offset_tso <= end_tso and all scans
            //    in this statement stay consistent.
            for (Map<Long, Cloud.TableStreamPartitionReadStatePB> partitionStates : fetchedStates.values()) {
                for (Map.Entry<Long, Cloud.TableStreamPartitionReadStatePB> partEntry : partitionStates.entrySet()) {
                    long partitionId = partEntry.getKey();
                    Pair<Long, Long> baseSnapshot = pinnedVersions.get(partitionId);
                    if (baseSnapshot == null) {
                        continue;
                    }
                    Cloud.TableStreamPartitionReadStatePB msState = partEntry.getValue();
                    if (mustAdoptMsState(baseSnapshot, msState)) {
                        pinnedVersions.put(partitionId, Pair.of(msState.getVisibleVersion(), msState.getEndTso()));
                    }
                }
            }

            // 4. Align every fetched stream partition read state to the final statement-pinned snapshot.
            for (Map.Entry<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> entry
                    : fetchedStates.entrySet()) {
                Map<Long, Cloud.TableStreamPartitionReadStatePB> target =
                        cachedReadStates.computeIfAbsent(entry.getKey(), ignored -> new LinkedHashMap<>());
                for (Map.Entry<Long, Cloud.TableStreamPartitionReadStatePB> partEntry : entry.getValue().entrySet()) {
                    long partitionId = partEntry.getKey();
                    Cloud.TableStreamPartitionReadStatePB aligned = alignReadState(
                            partEntry.getValue(), pinnedVersions.get(partitionId));
                    target.put(partitionId, aligned);
                }
            }
        }

        Map<Cloud.TableStreamIdentityPB, Map<Long, Cloud.TableStreamPartitionReadStatePB>> result =
                new LinkedHashMap<>();
        for (Map.Entry<Cloud.TableStreamIdentityPB, Set<Long>> entry : requestedPartitions.entrySet()) {
            Map<Long, Cloud.TableStreamPartitionReadStatePB> cached = cachedReadStates.get(entry.getKey());
            Map<Long, Cloud.TableStreamPartitionReadStatePB> selected = new LinkedHashMap<>();
            for (Long partitionId : entry.getValue()) {
                selected.put(partitionId, cached.get(partitionId));
            }
            result.put(entry.getKey(), selected);
        }
        return result;
    }

    private static boolean mustAdoptMsState(
            Pair<Long, Long> baseSnapshot, Cloud.TableStreamPartitionReadStatePB msState) {
        long tableVersion = baseSnapshot.first;
        long tableCommitTso = baseSnapshot.second;
        if (msState.getVisibleVersion() > 0 && tableVersion > msState.getVisibleVersion()) {
            return true;
        }
        if (tableVersion > Partition.PARTITION_INIT_VERSION && tableCommitTso <= 0) {
            return true;
        }
        if (msState.hasOffsetTso() && msState.getOffsetTso() > 0) {
            return tableVersion <= Partition.PARTITION_INIT_VERSION
                    || tableCommitTso <= 0
                    || msState.getOffsetTso() > tableCommitTso;
        }
        return false;
    }

    private static Cloud.TableStreamPartitionReadStatePB alignReadState(
            Cloud.TableStreamPartitionReadStatePB msState, Pair<Long, Long> baseSnapshot) {
        if (baseSnapshot == null) {
            return msState;
        }
        long tableVersion = baseSnapshot.first;
        long tableCommitTso = baseSnapshot.second;
        if (tableVersion == msState.getVisibleVersion() && tableCommitTso == msState.getEndTso()) {
            return msState;
        }
        if (tableVersion <= Partition.PARTITION_INIT_VERSION) {
            long alignedEndTso = msState.hasOffsetTso() ? msState.getOffsetTso() : -1L;
            return msState.toBuilder()
                    .setVisibleVersion(Partition.PARTITION_INIT_VERSION)
                    .setEndTso(alignedEndTso)
                    .build();
        }
        return msState.toBuilder()
                .setVisibleVersion(tableVersion)
                .setEndTso(tableCommitTso)
                .build();
    }
}
