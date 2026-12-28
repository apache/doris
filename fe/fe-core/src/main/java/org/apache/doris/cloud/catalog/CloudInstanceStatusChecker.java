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

package org.apache.doris.cloud.catalog;

import org.apache.doris.catalog.Env;
import org.apache.doris.cloud.CacheHotspotManager;
import org.apache.doris.cloud.CloudWarmUpJob;
import org.apache.doris.cloud.proto.Cloud;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.LogUtils;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.MasterDaemon;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.nereids.trees.plans.commands.WarmUpClusterCommand;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;



public class CloudInstanceStatusChecker extends MasterDaemon {
    private static final Logger LOG = LogManager.getLogger(CloudInstanceStatusChecker.class);
    private CloudSystemInfoService cloudSystemInfoService;
    // if find vcg failed sync, record it timestamp, virtual compute group id <-> timestamp
    private Map<String, Long> lastFailedSyncTimeMap = new ConcurrentHashMap<>();

    public CloudInstanceStatusChecker(CloudSystemInfoService cloudSystemInfoService) {
        super("cloud instance check", Config.cloud_cluster_check_interval_second * 1000L);
        this.cloudSystemInfoService = cloudSystemInfoService;
    }

    @Override
    protected void runAfterCatalogReady() {
        try {
            if (DebugPointUtil.isEnable("CloudInstanceStatusChecker.runAfterCatalogReady.pause")) {
                LOG.info("CloudInstanceStatusChecker.runAfterCatalogReady.pause phase={}",
                        DebugPointUtil.getDebugParamOrDefault(
                                "CloudInstanceStatusChecker.runAfterCatalogReady.pause", "phase", ""));
                return;
            }
            long start = System.currentTimeMillis();
            Cloud.GetInstanceResponse response = cloudSystemInfoService.getCloudInstance();
            if (!isResponseValid(response)) {
                return;
            }

            Cloud.InstanceInfoPB instance = response.getInstance();
            if (DebugPointUtil.isEnable("CloudInstanceStatusChecker.afterGetInstance.pause")
                    && instance.getClustersList().stream().anyMatch(c -> c.getClusterId().equals(
                            DebugPointUtil.getDebugParamOrDefault(
                                    "CloudInstanceStatusChecker.afterGetInstance.pause", "cluster_id", "")))) {
                LOG.info("CloudInstanceStatusChecker.afterGetInstance.pause phase={}",
                        DebugPointUtil.getDebugParamOrDefault(
                                "CloudInstanceStatusChecker.afterGetInstance.pause", "phase", ""));
                while (DebugPointUtil.isEnable("CloudInstanceStatusChecker.afterGetInstance.pause")) {
                    Thread.sleep(100);
                }
            }
            cloudSystemInfoService.setInstanceStatus(instance.getStatus());
            syncStorageVault(instance);
            processVirtualClusters(instance.getClustersList());
            // Add a log message to indicate that this thread is operating normally.
            LOG.info("finished to cloud instance checker. cost: {} ms",
                    System.currentTimeMillis() - start);
        } catch (Exception e) {
            LOG.warn("get instance from ms exception", e);
        }
    }

    private boolean isResponseValid(Cloud.GetInstanceResponse response) {
        if (response == null || !response.hasStatus() || !response.getStatus().hasCode()
                || response.getStatus().getCode() != Cloud.MetaServiceCode.OK) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("failed to get cloud instance due to incomplete response, "
                        + "cloud_unique_id={}, response={}",
                        LogUtils.maskCloudUniqueId(Config.cloud_unique_id), LogUtils.maskCloudUniqueIdInLog(response));
            }
            return false;
        }
        return true;
    }

    private void syncStorageVault(Cloud.InstanceInfoPB instance) {
        if (instance.getStorageVaultNamesCount() == 0) {
            return;
        }

        Map<String, String> vaultMap = new HashMap<>();
        int cnt = instance.getResourceIdsCount();
        for (int i = 0; i < cnt; i++) {
            String name = instance.getStorageVaultNames(i);
            String id = instance.getResourceIds(i);
            vaultMap.put(name, id);
        }
        Env.getCurrentEnv().getStorageVaultMgr().refreshVaultMap(vaultMap,
                Pair.of(instance.getDefaultStorageVaultName(), instance.getDefaultStorageVaultId()));
    }

    private void processVirtualClusters(List<Cloud.ClusterPB> clusters) {
        List<Cloud.ClusterPB> virtualClusters = new ArrayList<>();
        List<Cloud.ClusterPB> computeClusters = new ArrayList<>();
        categorizeClusters(clusters, virtualClusters, computeClusters);
        handleComputeClusters(computeClusters);
        Map<String, Cloud.ClusterPB> computeClustersByName = computeClusters.stream()
                .collect(Collectors.toMap(Cloud.ClusterPB::getClusterName, computeCluster -> computeCluster));
        Map<String, String> computeClusterIdsByNameInFe = cloudSystemInfoService.getCloudClusterNameToId(false);
        List<Cloud.ClusterPB> reconciledVirtualClusters =
                handleVirtualClusters(virtualClusters, computeClustersByName, computeClusterIdsByNameInFe);
        // A rejected update still proves that the group exists in MS, so use the full snapshot for removal.
        removeObsoleteVirtualGroups(virtualClusters);
        cloudSystemInfoService.refreshComputeGroupNames(reconciledVirtualClusters);
    }

    private void handleComputeClusters(List<Cloud.ClusterPB> computeClusters) {
        for (Cloud.ClusterPB computeClusterInMs : computeClusters) {
            CloudComputeGroupMeta computeGroupInFe = cloudSystemInfoService
                    .getComputeGroupById(computeClusterInMs.getClusterId());
            if (computeGroupInFe == null) {
                // cluster checker will sync it
                if (LOG.isInfoEnabled()) {
                    LOG.info("found compute cluster {} in ms, but not in fe mem, "
                            + "it may be wait cluster checker to sync, ignore it",
                            LogUtils.maskCloudUniqueIdInLog(computeClusterInMs));
                }
            } else {
                // exist compute group, resync properties from the authoritative MS snapshot
                computeGroupInFe.setProperties(computeClusterInMs.getPropertiesMap());
            }
        }
    }

    private void categorizeClusters(List<Cloud.ClusterPB> clusters,
                                    List<Cloud.ClusterPB> virtualClusters, List<Cloud.ClusterPB> computeClusters) {
        for (Cloud.ClusterPB cluster : clusters) {
            if (!cluster.hasType()) {
                if (LOG.isWarnEnabled()) {
                    LOG.warn("found a cluster {} which has no type", LogUtils.maskCloudUniqueIdInLog(cluster));
                }
                continue;
            }
            if (Cloud.ClusterPB.Type.COMPUTE == cluster.getType()) {
                computeClusters.add(cluster);
            }
            if (Cloud.ClusterPB.Type.VIRTUAL == cluster.getType()) {
                virtualClusters.add(cluster);
            }
        }
    }

    private List<Cloud.ClusterPB> handleVirtualClusters(List<Cloud.ClusterPB> virtualGroups,
                                       Map<String, Cloud.ClusterPB> computeClustersByName,
                                       Map<String, String> computeClusterIdsByNameInFe) {
        List<Cloud.ClusterPB> reconciledGroups = new ArrayList<>();
        for (Cloud.ClusterPB virtualGroupInMs : virtualGroups) {
            CloudComputeGroupMeta virtualGroupInFe = cloudSystemInfoService
                    .getComputeGroupById(virtualGroupInMs.getClusterId());
            boolean reconciled;
            if (virtualGroupInFe != null) {
                reconciled = handleExistingVirtualComputeGroup(virtualGroupInMs, virtualGroupInFe,
                        computeClustersByName, computeClusterIdsByNameInFe);
            } else {
                reconciled = handleNewVirtualComputeGroup(virtualGroupInMs,
                        computeClustersByName, computeClusterIdsByNameInFe);
            }
            // Rejected renames must not publish a name for metadata whose update was rejected.
            if (!reconciled) {
                continue;
            }
            reconciledGroups.add(virtualGroupInMs);
            // just fe master gen file cache sync task
            if (Env.getCurrentEnv().isMaster()) {
                // get again in fe mem
                virtualGroupInFe = cloudSystemInfoService
                    .getComputeGroupById(virtualGroupInMs.getClusterId());
                if (virtualGroupInFe == null) {
                    if (LOG.isInfoEnabled()) {
                        LOG.info("virtual compute can not find virtual group {} after handle, may be a empty vcg",
                                LogUtils.maskCloudUniqueIdInLog(virtualGroupInMs));
                    }
                    continue;
                }
                syncFileCacheTasksForVirtualGroup(virtualGroupInMs, virtualGroupInFe);
            }
        }
        return reconciledGroups;
    }

    private void cancelCacheJobs(CloudComputeGroupMeta vcgInFe, List<String> jobIds) {
        CacheHotspotManager cacheHotspotManager = ((CloudEnv) Env.getCurrentEnv()).getCacheHotspotMgr();
        if (!jobIds.isEmpty()) {
            LOG.info("warmup-vcg cancel-cache-jobs vcgName={} activeComputeGroup={} standbyComputeGroup={} "
                            + "jobIds={}",
                    vcgInFe.getName(), vcgInFe.getActiveComputeGroup(), vcgInFe.getStandbyComputeGroup(), jobIds);
        }
        for (String jobId : jobIds) {
            try {
                if (Env.getCurrentEnv().isMaster()) {
                    // cancel old jobId, will write editlog, so just master can do
                    cacheHotspotManager.cancel(Long.parseLong(jobId), "vcg cancel");
                    LOG.info("virtual compute group {}, cancel jobId {}", vcgInFe.getName(), jobId);
                }
            } catch (DdlException e) {
                LOG.warn("virtual compute err, name {}, failed to cancel expired jobId failed {}",
                        vcgInFe.getName(), jobId, e);
            }
        }
    }

    private void checkNeedRebuildFileCache(CloudComputeGroupMeta virtualGroupInFe, List<String> jobIdsInMs) {
        CacheHotspotManager cacheHotspotManager = ((CloudEnv) Env.getCurrentEnv()).getCacheHotspotMgr();
        // check jobIds in Ms valid, if been cancelled, start new jobs
        for (String jobId : jobIdsInMs) {
            CloudWarmUpJob job = cacheHotspotManager.getCloudWarmUpJob(Long.parseLong(jobId));
            if (job == null) {
                LOG.warn("virtual compute err, clusterName {} jobId {} not found, need rebuild file cache",
                        virtualGroupInFe.getName(), jobId);
                virtualGroupInFe.setNeedRebuildFileCache(true);
                return;
            }
            if (job.getSrcClusterName() == null || job.getDstClusterName() == null) {
                LOG.info("may be Upgrade after downgrade, warm up job info lost,"
                        + " so just rebuild job, clusterName {}, jobId {}",
                        virtualGroupInFe.getName(), jobId);
                virtualGroupInFe.setNeedRebuildFileCache(true);
                return;
            }
            // check src
            String expectedSrc = virtualGroupInFe.getActiveComputeGroup();
            if (!job.getSrcClusterName().equals(expectedSrc)) {
                LOG.debug("file cache job src mismatch: jobId {} jobSrc {} expectedSrc {}, need rebuild",
                        jobId, job.getSrcClusterName(), expectedSrc);
                virtualGroupInFe.setNeedRebuildFileCache(true);
                return;
            }
            // check dest
            String expectedDst = virtualGroupInFe.getStandbyComputeGroup();
            if (!job.getDstClusterName().equals(expectedDst)) {
                LOG.debug("file cache job dest mismatch: jobId {} jobDst {} expectedDst {}, need rebuild",
                        jobId, job.getDstClusterName(), expectedDst);
                virtualGroupInFe.setNeedRebuildFileCache(true);
                return;
            }
            // check job state
            CloudWarmUpJob.JobState jobState = job.getJobState();
            if (jobState == CloudWarmUpJob.JobState.CANCELLED) {
                LOG.warn("virtual compute err, clusterName {} jobId {} has been cancelled, need rebuild",
                        virtualGroupInFe.getName(), jobId);
                virtualGroupInFe.setNeedRebuildFileCache(true);
                return;
            }
        }
    }

    /**
     * Generates and synchronizes file cache related tasks for virtual computing groups on the FE master.
     */
    private void syncFileCacheTasksForVirtualGroup(
            Cloud.ClusterPB virtualGroupInMs, CloudComputeGroupMeta virtualGroupInFe) {
        if (!virtualGroupInMs.hasClusterPolicy()) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("virtual compute err, clusterName {}, no cluster policy {}",
                        virtualGroupInFe.getName(), LogUtils.maskCloudUniqueIdInLog(virtualGroupInMs));
            }
            return;
        }
        CacheHotspotManager cacheHotspotManager = ((CloudEnv) Env.getCurrentEnv()).getCacheHotspotMgr();
        List<String> jobIdsInMs =
                new ArrayList<>(virtualGroupInMs.getClusterPolicy().getCacheWarmupJobidsList());

        checkNeedRebuildFileCache(virtualGroupInFe, jobIdsInMs);
        LOG.debug("virtual compute group {}, get from ms file cache sync task jobIds {}",
                virtualGroupInFe, jobIdsInMs);
        // virtual group has been changed in before step
        if (virtualGroupInFe.isNeedRebuildFileCache()) {
            String srcCg = virtualGroupInFe.getActiveComputeGroup();
            String dstCg = virtualGroupInFe.getStandbyComputeGroup();
            try {
                LOG.info("warmup-vcg rebuild-start vcgName={} srcCluster={} dstCluster={} subComputeGroups={} "
                                + "oldJobIds={}",
                        virtualGroupInFe.getName(), srcCg, dstCg, virtualGroupInFe.getSubComputeGroups(),
                        jobIdsInMs);
                cacheHotspotManager.cancelTableLevelLoadEventWarmUpJobsForVirtualComputeGroup(
                        virtualGroupInFe.getName(), srcCg, dstCg, virtualGroupInFe.getSubComputeGroups(),
                        "vcg cancel table-level load-event warm up job before rebuilding file cache jobs");
                cancelCacheJobs(virtualGroupInFe, jobIdsInMs);

                // all
                Map<String, String> periodicProperties = new HashMap<>();
                // "sync_mode" = "periodic", "sync_interval_sec" = "fetch_cluster_cache_hotspot_interval_ms"
                periodicProperties.put("sync_mode", "periodic");
                long syncInterValSec = Config.fetch_cluster_cache_hotspot_interval_ms / 1000;
                if (syncInterValSec <= 0) {
                    LOG.warn("invalid Config fetch_cluster_cache_hotspot_interval_ms set it to 600s");
                    syncInterValSec = 600;
                }
                periodicProperties.put("sync_interval_sec", String.valueOf(syncInterValSec));
                WarmUpClusterCommand periodicStmtPeriodic =
                        new WarmUpClusterCommand(Collections.emptyList(), srcCg, dstCg,
                            true, false, periodicProperties);
                long jobIdPeriodic = cacheHotspotManager.createJob(periodicStmtPeriodic);

                // load event
                Map<String, String> eventProperties = new HashMap<>();
                // "sync_mode" = "event_driven", "sync_event" = "load"
                eventProperties.put("sync_mode", "event_driven");
                eventProperties.put("sync_event", "load");
                WarmUpClusterCommand eventStmtPeriodic =
                        new WarmUpClusterCommand(Collections.emptyList(), srcCg, dstCg,
                            true, false, eventProperties);
                long jobIdEvent = cacheHotspotManager.createJob(eventStmtPeriodic);
                // send jobIds to ms
                List<String> newJobIds = Arrays.asList(Long.toString(jobIdPeriodic), Long.toString(jobIdEvent));
                boolean updated = CloudSystemInfoService.updateFileCacheJobIds(virtualGroupInFe, newJobIds);
                if (!updated) {
                    LOG.warn("warmup-vcg rebuild-failed vcgName={} srcCluster={} dstCluster={} "
                                    + "createdPeriodicJobId={} createdEventJobId={} oldJobIds={} "
                                    + "failureReason=failed to update new job ids to ms",
                            virtualGroupInFe.getName(), srcCg, dstCg, jobIdPeriodic, jobIdEvent, jobIdsInMs);
                    cancelCacheJobs(virtualGroupInFe, newJobIds);
                    return;
                }
                virtualGroupInFe.getPolicy().setCacheWarmupJobIds(newJobIds);
                LOG.info("warmup-vcg rebuild-finish vcgName={} srcCluster={} dstCluster={} "
                                + "createdPeriodicJobId={} createdEventJobId={} oldJobIds={}",
                        virtualGroupInFe.getName(), srcCg, dstCg, jobIdPeriodic, jobIdEvent, jobIdsInMs);
            } catch (AnalysisException e) {
                LOG.warn("warmup-vcg rebuild-failed vcgName={} srcCluster={} dstCluster={} oldJobIds={} "
                                + "failureReason={}",
                        virtualGroupInFe.getName(), srcCg, dstCg, jobIdsInMs, e.getMessage(), e);
                return;
            }
            virtualGroupInFe.setNeedRebuildFileCache(false);
        }
    }

    private boolean handleExistingVirtualComputeGroup(
            Cloud.ClusterPB clusterInMs, CloudComputeGroupMeta virtualGroupInFe,
            Map<String, Cloud.ClusterPB> computeClustersByName,
            Map<String, String> computeClusterIdsByNameInFe) {
        if (!isClusterIdConsistent(clusterInMs, virtualGroupInFe)) {
            return false;
        }

        if (!isClusterPolicyValid(clusterInMs)) {
            return false;
        }

        if (!areSubComputeGroupsValid(clusterInMs, virtualGroupInFe)) {
            return false;
        }

        checkSubClusters(clusterInMs.getClusterNamesList(), clusterInMs,
                computeClustersByName, computeClusterIdsByNameInFe);
        diffAndUpdateComputeGroup(clusterInMs, virtualGroupInFe);
        return true;
    }

    private boolean isClusterIdConsistent(Cloud.ClusterPB cluster, CloudComputeGroupMeta computeGroup) {
        if (!cluster.getClusterId().equals(computeGroup.getId())) {
            LOG.warn("virtual compute err, group id changed, in fe={} but in ms={}, "
                    + "verbose {}, please check it",
                    computeGroup.getId(), cluster.getClusterId(), computeGroup);
            return false;
        }
        return true;
    }

    private boolean isClusterPolicyValid(Cloud.ClusterPB cluster) {
        if (!cluster.hasClusterPolicy()) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("virtual compute err, no cluster policy {}", LogUtils.maskCloudUniqueIdInLog(cluster));
            }
        }
        if (!cluster.getClusterPolicy().hasType()
                || cluster.getClusterPolicy().getType() != Cloud.ClusterPolicy.PolicyType.ActiveStandby) {
            LOG.warn("virtual compute err, current just support Virtual compute group policy ActiveStandby");
            return false;
        }
        if (cluster.getClusterPolicy().getStandbyClusterNamesList().size() != 1) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("virtual compute err, current just support one Standby compute group policy ActiveStandby,"
                        + " verbose {}", LogUtils.maskCloudUniqueIdInLog(cluster));
            }
            return false;
        }
        return true;
    }

    private boolean areSubComputeGroupsValid(Cloud.ClusterPB clusterInMs, CloudComputeGroupMeta virtualGroupInFe) {
        List<String> subComputeGroups = clusterInMs.getClusterNamesList();
        if (subComputeGroups.isEmpty() || virtualGroupInFe.getSubComputeGroups() == null) {
            LOG.warn("virtual compute err, please check it, verbose {}", virtualGroupInFe);
            return false;
        }
        if (subComputeGroups.size() != virtualGroupInFe.getSubComputeGroups().size() || subComputeGroups.size() != 2) {
            LOG.warn("virtual compute err, sub compute group in fe {}, in ms {}",
                    virtualGroupInFe, subComputeGroups);
            return false;
        }
        return true;
    }

    private void diffAndUpdateComputeGroup(Cloud.ClusterPB cluster, CloudComputeGroupMeta computeGroup) {
        // vcg rename logic, here cluster_id same, but cluster_name changed, so vcg renamed
        String clusterNameInMs = cluster.getClusterName();
        String computeGroupNameInFe = computeGroup.getName();
        if (!clusterNameInMs.equals(computeGroupNameInFe)) {
            LOG.info("virtual compute group renamed from {} to {}", computeGroupNameInFe, clusterNameInMs);
            computeGroup.setName(clusterNameInMs);
            cloudSystemInfoService.renameVirtualComputeGroup(computeGroup.getId(), computeGroupNameInFe, computeGroup);
        }

        List<String> subCgsInFe = computeGroup.getSubComputeGroups();
        List<String> subCgsInMs = new ArrayList<>(cluster.getClusterNamesList());
        Collections.sort(subCgsInFe);
        Collections.sort(subCgsInMs);

        if (!subCgsInFe.equals(subCgsInMs)) {
            LOG.info("virtual compute group change sub cgs from {} to {}", subCgsInFe, subCgsInMs);
            computeGroup.setSubComputeGroups(subCgsInMs);
            computeGroup.setNeedRebuildFileCache(true);
        }

        if (!cluster.getClusterPolicy().getActiveClusterName()
                .equals(computeGroup.getPolicy().activeComputeGroup)) {
            LOG.info("virtual compute group change active group from {} to {}",
                    computeGroup.getPolicy().activeComputeGroup,
                    cluster.getClusterPolicy().getActiveClusterName());
            computeGroup.getPolicy().setActiveComputeGroup(cluster.getClusterPolicy().getActiveClusterName());
            computeGroup.setNeedRebuildFileCache(true);
        }

        if (!cluster.getClusterPolicy().getStandbyClusterNames(0)
                .equals(computeGroup.getPolicy().standbyComputeGroup)) {
            LOG.info("virtual compute group change standby group from {} to {}",
                    computeGroup.getPolicy().standbyComputeGroup,
                    cluster.getClusterPolicy().getStandbyClusterNames(0));
            computeGroup.getPolicy().setStandbyComputeGroup(cluster.getClusterPolicy().getStandbyClusterNames(0));
            computeGroup.setNeedRebuildFileCache(true);
        }

        if (cluster.getClusterPolicy().getFailoverFailureThreshold()
                != computeGroup.getPolicy().failoverFailureThreshold) {
            LOG.info("virtual compute group change failover failure threshold from {} to {}",
                    computeGroup.getPolicy().failoverFailureThreshold,
                    cluster.getClusterPolicy().getFailoverFailureThreshold());
            computeGroup.getPolicy()
                    .setFailoverFailureThreshold(cluster.getClusterPolicy().getFailoverFailureThreshold());
        }

        if (cluster.getClusterPolicy().getUnhealthyNodeThresholdPercent()
                != computeGroup.getPolicy().unhealthyNodeThresholdPercent) {
            LOG.info("virtual compute group change unhealthy node threshold from {} to {}",
                    computeGroup.getPolicy().unhealthyNodeThresholdPercent,
                    cluster.getClusterPolicy().getUnhealthyNodeThresholdPercent());
            computeGroup.getPolicy()
                    .setUnhealthyNodeThresholdPercent(cluster.getClusterPolicy().getUnhealthyNodeThresholdPercent());
        }

        List<String> jobIdsInMs =
                new ArrayList<>(cluster.getClusterPolicy().getCacheWarmupJobidsList());
        List<String> jobIdsInFe = computeGroup.getPolicy().getCacheWarmupJobIds();
        if (!jobIdsInMs.equals(jobIdsInFe)) {
            LOG.debug("set exist vcg {}, jobIds in FE {} in Ms ms {}",
                    cluster.getClusterName(), jobIdsInFe, jobIdsInMs);
            computeGroup.getPolicy().setCacheWarmupJobIds(jobIdsInMs);
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("after diff virtual cg info {}", computeGroup);
        }
    }

    private boolean handleNewVirtualComputeGroup(
            Cloud.ClusterPB cluster, Map<String, Cloud.ClusterPB> computeClustersByName,
            Map<String, String> computeClusterIdsByNameInFe) {
        List<String> subComputeGroups = cluster.getClusterNamesList();
        if (subComputeGroups.isEmpty()) {
            if (LOG.isInfoEnabled()) {
                LOG.info("found virtual cluster {} which has no sub clusters, skip empty virtual cluster",
                        LogUtils.maskCloudUniqueIdInLog(cluster));
            }
            return false;
        }
        if (subComputeGroups.size() != 2) {
            LOG.warn("virtual compute err, sub compute group size not eq 2, in ms {}", subComputeGroups);
            return false;
        }
        if (!cluster.hasClusterPolicy()) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("virtual compute err, no cluster policy {}", LogUtils.maskCloudUniqueIdInLog(cluster));
            }
            return false;
        }
        if (!cluster.getClusterPolicy().hasActiveClusterName()) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("virtual compute err, active cluster empty in ms {}",
                        LogUtils.maskCloudUniqueIdInLog(cluster));
            }
            return false;
        }
        if (cluster.getClusterPolicy().getStandbyClusterNamesList().size() != 1) {
            if (LOG.isWarnEnabled()) {
                LOG.warn("virtual compute err, standby cluster size not eq 1 in ms {}",
                        LogUtils.maskCloudUniqueIdInLog(cluster));
            }
            return false;
        }
        checkSubClusters(subComputeGroups, cluster, computeClustersByName, computeClusterIdsByNameInFe);
        CloudComputeGroupMeta computeGroup = new CloudComputeGroupMeta(cluster.getClusterId(),
                cluster.getClusterName(), CloudComputeGroupMeta.ComputeTypeEnum.VIRTUAL);
        computeGroup.setSubComputeGroups(new ArrayList<>(subComputeGroups));
        CloudComputeGroupMeta.Policy policy = new CloudComputeGroupMeta.Policy();
        policy.setActiveComputeGroup(cluster.getClusterPolicy().getActiveClusterName());
        policy.setStandbyComputeGroup(cluster.getClusterPolicy().getStandbyClusterNames(0));
        policy.setFailoverFailureThreshold(cluster.getClusterPolicy().getFailoverFailureThreshold());
        policy.setUnhealthyNodeThresholdPercent(cluster.getClusterPolicy().getUnhealthyNodeThresholdPercent());
        computeGroup.setPolicy(policy);
        computeGroup.setNeedRebuildFileCache(true);
        cloudSystemInfoService.addComputeGroup(cluster.getClusterId(), computeGroup);
        MetricRepo.registerCloudMetrics(cluster.getClusterId(), cluster.getClusterName());
        return true;
    }

    private void checkSubClusters(List<String> subClusterNames, Cloud.ClusterPB cluster,
                                  Map<String, Cloud.ClusterPB> computeClustersByName,
                                  Map<String, String> computeClusterIdsByNameInFe) {
        boolean allSubClustersExist = true;
        for (String subClusterName : subClusterNames) {
            Cloud.ClusterPB subClusterInMs = computeClustersByName.get(subClusterName);
            String subClusterIdInFe = computeClusterIdsByNameInFe.get(subClusterName);
            boolean sameSubClusterInFe = subClusterInMs != null
                    && subClusterInMs.getClusterId().equals(subClusterIdInFe);
            // Empty compute groups exist only in MS because FE builds its mapping from BE nodes.
            boolean emptySubClusterOnlyInMs = subClusterInMs != null && subClusterInMs.getNodesCount() == 0
                    && subClusterIdInFe == null;
            if (!sameSubClusterInFe && !emptySubClusterOnlyInMs) {
                allSubClustersExist = false;
                handleFailedSync(cluster, subClusterName, subClusterInMs, subClusterIdInFe);
            }
        }
        if (allSubClustersExist) {
            lastFailedSyncTimeMap.remove(cluster.getClusterId());
        }
    }

    private void handleFailedSync(Cloud.ClusterPB cluster, String subClusterName,
                                  Cloud.ClusterPB subClusterInMs, String subClusterIdInFe) {
        if (!lastFailedSyncTimeMap.containsKey(cluster.getClusterId())) {
            lastFailedSyncTimeMap.put(cluster.getClusterId(), System.currentTimeMillis());
        } else {
            if (subClusterInMs == null) {
                LOG.warn("ms cant find {}, current fe cluster id: {}, it may be dropped or renamed",
                        subClusterName, subClusterIdInFe);
            } else if (subClusterIdInFe == null) {
                LOG.warn("fe mem cant find {}, it may be wait cluster check to sync", subClusterName);
            } else {
                LOG.warn("sub cluster id mismatch for {}, fe id: {}, ms id: {}, "
                                + "it may be wait cluster check to sync",
                        subClusterName, subClusterIdInFe, subClusterInMs.getClusterId());
            }
            // sub cluster may be dropped or rename, or fe may be slowly,
            // need manual intervention
            if (System.currentTimeMillis() - lastFailedSyncTimeMap.get(cluster.getClusterId())
                    > 3 * Config.cloud_cluster_check_interval_second * 1000L) {
                LOG.warn("virtual compute err, cant find cluster info by cluster checker, "
                        + "sub cluster: {}, virtual cluster: {}", subClusterName, cluster.getClusterName());
            }
        }
    }

    private void removeObsoleteVirtualGroups(List<Cloud.ClusterPB> virtualClusters) {
        List<String> msVirtualClusters = virtualClusters.stream().map(Cloud.ClusterPB::getClusterId)
                .collect(Collectors.toList());
        for (CloudComputeGroupMeta computeGroup : cloudSystemInfoService.getComputeGroups(true)) {
            // in fe mem, but not in meta server
            if (!msVirtualClusters.contains(computeGroup.getId())) {
                LOG.info("virtual compute group {} will be removed.", computeGroup.getName());
                lastFailedSyncTimeMap.remove(computeGroup.getId());
                MetricRepo.unregisterCloudMetrics(computeGroup.getId(), computeGroup.getName(),
                        Collections.emptyList());
                cloudSystemInfoService.removeComputeGroup(computeGroup.getId(), computeGroup.getName());
                // cancel invalid job
                if (!computeGroup.getPolicy().getCacheWarmupJobIds().isEmpty()) {
                    cancelCacheJobs(computeGroup, computeGroup.getPolicy().getCacheWarmupJobIds());
                }
            }
        }
    }
}
