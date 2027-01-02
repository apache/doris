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

package org.apache.doris.service;

import org.apache.doris.analysis.PartitionExprUtil;
import org.apache.doris.analysis.PartitionKeyDesc;
import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.SinglePartitionDesc;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.arrowflight.FlightSqlQueryCancellation;
import org.apache.doris.auth.certificate.CertificateAuthDecision;
import org.apache.doris.auth.certificate.CertificateRuntimeAuthFactory;
import org.apache.doris.auth.certificate.CertificateRuntimeAuthService;
import org.apache.doris.auth.certificate.ForwardedCertificateInfo;
import org.apache.doris.auth.certificate.StreamLoadCertificateAuthHelper;
import org.apache.doris.backup.BackupJobInfo;
import org.apache.doris.backup.BackupMeta;
import org.apache.doris.backup.Snapshot;
import org.apache.doris.binlog.BinlogLagInfo;
import org.apache.doris.catalog.AutoIncrementGenerator;
import org.apache.doris.catalog.CloudTabletStatMgr;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.EnvFactory;
import org.apache.doris.catalog.InfoSchemaDb;
import org.apache.doris.catalog.MaterializedIndex;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionInfo;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.Replica;
import org.apache.doris.catalog.Table;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.TableKeyMeta;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TabletMeta;
import org.apache.doris.catalog.View;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.cloud.CloudWarmUpJob;
import org.apache.doris.cloud.catalog.CloudEnv;
import org.apache.doris.cloud.catalog.CloudPartition;
import org.apache.doris.cloud.catalog.CloudReplica;
import org.apache.doris.cloud.catalog.CloudTablet;
import org.apache.doris.cloud.proto.Cloud.CommitTxnResponse;
import org.apache.doris.cloud.proto.Cloud.GetTabletStatsResponse;
import org.apache.doris.cloud.system.CloudSystemInfoService;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.AuthenticationException;
import org.apache.doris.common.CaseSensibility;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.DuplicatedRequestException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.IncrWindowNotReadyException;
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.LabelAlreadyUsedException;
import org.apache.doris.common.LoadException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.PatternMatcher;
import org.apache.doris.common.PatternMatcherException;
import org.apache.doris.common.QuotaExceedException;
import org.apache.doris.common.Status;
import org.apache.doris.common.ThriftServerContext;
import org.apache.doris.common.ThriftServerEventProcessor;
import org.apache.doris.common.UserException;
import org.apache.doris.common.Version;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.util.DebugPointUtil;
import org.apache.doris.common.util.DebugPointUtil.DebugPoint;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.ThriftLogHelper;
import org.apache.doris.common.util.Util;
import org.apache.doris.cooldown.CooldownDelete;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.ExternalCatalog;
import org.apache.doris.datasource.ExternalDatabase;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.doris.RemoteOlapTable;
import org.apache.doris.datasource.split.SplitSource;
import org.apache.doris.encryption.EncryptionKey;
import org.apache.doris.info.TableRefInfo;
import org.apache.doris.insertoverwrite.InsertOverwriteManager;
import org.apache.doris.insertoverwrite.InsertOverwriteUtil;
import org.apache.doris.load.EtlJobType;
import org.apache.doris.load.StreamLoadHandler;
import org.apache.doris.load.loadv2.LoadManager;
import org.apache.doris.load.routineload.ErrorReason;
import org.apache.doris.load.routineload.RoutineLoadJob;
import org.apache.doris.load.routineload.RoutineLoadJob.JobState;
import org.apache.doris.load.routineload.RoutineLoadManager;
import org.apache.doris.master.MasterImpl;
import org.apache.doris.meta.MetaContext;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.AuthenticationProtocol;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.trees.plans.PlanNodeAndHash;
import org.apache.doris.nereids.trees.plans.commands.RestoreCommand;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionLikeOp;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.LabelNameInfo;
import org.apache.doris.nereids.trees.plans.commands.info.ReplacePartitionOp;
import org.apache.doris.nereids.trees.plans.distribute.PipelineDistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.AssignedJob;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.planner.GroupCommitPlanner;
import org.apache.doris.planner.OlapTableSink;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectProcessor;
import org.apache.doris.qe.Coordinator;
import org.apache.doris.qe.HttpStreamParams;
import org.apache.doris.qe.MasterCatalogExecutor;
import org.apache.doris.qe.MasterOpExecutor;
import org.apache.doris.qe.MysqlConnectProcessor;
import org.apache.doris.qe.QeProcessorImpl;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.qe.TimeBasedChangeVisibleWaiter;
import org.apache.doris.qe.VariableMgr;
import org.apache.doris.resource.BackendSelection;
import org.apache.doris.resource.BackendSelectionManager;
import org.apache.doris.statistics.analysis.AnalysisManager;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.statistics.cache.InvalidateStatsTarget;
import org.apache.doris.statistics.cache.StatisticsCacheKey;
import org.apache.doris.statistics.cache.UpdatePartitionStatsTarget;
import org.apache.doris.statistics.hbo.RecentRunsPlanStatistics;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.query.QueryStats;
import org.apache.doris.statistics.repository.ColStatsData;
import org.apache.doris.system.Backend;
import org.apache.doris.system.Frontend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.tablefunction.MetadataGenerator;
import org.apache.doris.thrift.FrontendService;
import org.apache.doris.thrift.TAbortRemoteTxnRequest;
import org.apache.doris.thrift.TAbortRemoteTxnResult;
import org.apache.doris.thrift.TAcquireTimeBasedChangeReadFenceRequest;
import org.apache.doris.thrift.TAcquireTimeBasedChangeReadFenceResult;
import org.apache.doris.thrift.TAddOrDropPartitionsRequest;
import org.apache.doris.thrift.TAddOrDropPartitionsResult;
import org.apache.doris.thrift.TAutoIncrementRangeRequest;
import org.apache.doris.thrift.TAutoIncrementRangeResult;
import org.apache.doris.thrift.TBackend;
import org.apache.doris.thrift.TBeginRemoteTxnRequest;
import org.apache.doris.thrift.TBeginRemoteTxnResult;
import org.apache.doris.thrift.TBeginTxnRequest;
import org.apache.doris.thrift.TBeginTxnResult;
import org.apache.doris.thrift.TBinlog;
import org.apache.doris.thrift.TCertBasedAuth;
import org.apache.doris.thrift.TCheckAuthRequest;
import org.apache.doris.thrift.TCheckAuthResult;
import org.apache.doris.thrift.TColumnDef;
import org.apache.doris.thrift.TColumnDesc;
import org.apache.doris.thrift.TColumnInfo;
import org.apache.doris.thrift.TCommitRemoteTxnRequest;
import org.apache.doris.thrift.TCommitRemoteTxnResult;
import org.apache.doris.thrift.TCommitTxnRequest;
import org.apache.doris.thrift.TCommitTxnResult;
import org.apache.doris.thrift.TConfirmUnusedRemoteFilesRequest;
import org.apache.doris.thrift.TConfirmUnusedRemoteFilesResult;
import org.apache.doris.thrift.TCreatePartitionRequest;
import org.apache.doris.thrift.TCreatePartitionResult;
import org.apache.doris.thrift.TDescribeTablesParams;
import org.apache.doris.thrift.TDescribeTablesResult;
import org.apache.doris.thrift.TEncryptionAlgorithm;
import org.apache.doris.thrift.TEncryptionKey;
import org.apache.doris.thrift.TFetchLoadJobRequest;
import org.apache.doris.thrift.TFetchLoadJobResult;
import org.apache.doris.thrift.TFetchResourceResult;
import org.apache.doris.thrift.TFetchRoutineLoadJobRequest;
import org.apache.doris.thrift.TFetchRoutineLoadJobResult;
import org.apache.doris.thrift.TFetchRunningQueriesRequest;
import org.apache.doris.thrift.TFetchRunningQueriesResult;
import org.apache.doris.thrift.TFetchSchemaTableDataRequest;
import org.apache.doris.thrift.TFetchSchemaTableDataResult;
import org.apache.doris.thrift.TFetchSplitBatchRequest;
import org.apache.doris.thrift.TFetchSplitBatchResult;
import org.apache.doris.thrift.TFinishTaskRequest;
import org.apache.doris.thrift.TFrontendPingFrontendRequest;
import org.apache.doris.thrift.TFrontendPingFrontendResult;
import org.apache.doris.thrift.TFrontendPingFrontendStatusCode;
import org.apache.doris.thrift.TFrontendReportAliveSessionRequest;
import org.apache.doris.thrift.TFrontendReportAliveSessionResult;
import org.apache.doris.thrift.TFrontendSyncCloudVersionRequest;
import org.apache.doris.thrift.TGetBackendMetaRequest;
import org.apache.doris.thrift.TGetBackendMetaResult;
import org.apache.doris.thrift.TGetBinlogLagResult;
import org.apache.doris.thrift.TGetBinlogRequest;
import org.apache.doris.thrift.TGetBinlogResult;
import org.apache.doris.thrift.TGetColumnInfoRequest;
import org.apache.doris.thrift.TGetColumnInfoResult;
import org.apache.doris.thrift.TGetDbsParams;
import org.apache.doris.thrift.TGetDbsResult;
import org.apache.doris.thrift.TGetEncryptionKeysRequest;
import org.apache.doris.thrift.TGetEncryptionKeysResult;
import org.apache.doris.thrift.TGetMasterTokenRequest;
import org.apache.doris.thrift.TGetMasterTokenResult;
import org.apache.doris.thrift.TGetMetaDB;
import org.apache.doris.thrift.TGetMetaRequest;
import org.apache.doris.thrift.TGetMetaResult;
import org.apache.doris.thrift.TGetMetaTable;
import org.apache.doris.thrift.TGetOlapTableMetaRequest;
import org.apache.doris.thrift.TGetOlapTableMetaResult;
import org.apache.doris.thrift.TGetQueryStatsRequest;
import org.apache.doris.thrift.TGetSnapshotRequest;
import org.apache.doris.thrift.TGetSnapshotResult;
import org.apache.doris.thrift.TGetTableTDEInfoRequest;
import org.apache.doris.thrift.TGetTableTDEInfoResult;
import org.apache.doris.thrift.TGetTablesParams;
import org.apache.doris.thrift.TGetTablesResult;
import org.apache.doris.thrift.TGetTabletReplicaInfosRequest;
import org.apache.doris.thrift.TGetTabletReplicaInfosResult;
import org.apache.doris.thrift.TGroupCommitInfo;
import org.apache.doris.thrift.TIncrWindowNotReady;
import org.apache.doris.thrift.TInitExternalCtlMetaRequest;
import org.apache.doris.thrift.TInitExternalCtlMetaResult;
import org.apache.doris.thrift.TInsertOverwriteRecordRequest;
import org.apache.doris.thrift.TInsertOverwriteRecordResult;
import org.apache.doris.thrift.TInsertOverwriteRegisterRequest;
import org.apache.doris.thrift.TInsertOverwriteRegisterResult;
import org.apache.doris.thrift.TInsertOverwriteTaskRequest;
import org.apache.doris.thrift.TInsertOverwriteTaskResult;
import org.apache.doris.thrift.TInvalidateFollowerStatsCacheRequest;
import org.apache.doris.thrift.TListPrivilegesResult;
import org.apache.doris.thrift.TListTableMetadataNameIdsResult;
import org.apache.doris.thrift.TListTableStatusResult;
import org.apache.doris.thrift.TLoadJob;
import org.apache.doris.thrift.TLoadTxn2PCRequest;
import org.apache.doris.thrift.TLoadTxn2PCResult;
import org.apache.doris.thrift.TLoadTxnBeginRequest;
import org.apache.doris.thrift.TLoadTxnBeginResult;
import org.apache.doris.thrift.TLoadTxnCommitRequest;
import org.apache.doris.thrift.TLoadTxnCommitResult;
import org.apache.doris.thrift.TLoadTxnRollbackRequest;
import org.apache.doris.thrift.TLoadTxnRollbackResult;
import org.apache.doris.thrift.TLockBinlogRequest;
import org.apache.doris.thrift.TLockBinlogResult;
import org.apache.doris.thrift.TMasterAddressRequest;
import org.apache.doris.thrift.TMasterAddressResult;
import org.apache.doris.thrift.TMasterOpRequest;
import org.apache.doris.thrift.TMasterOpResult;
import org.apache.doris.thrift.TMasterResult;
import org.apache.doris.thrift.TMaxComputeBlockIdRequest;
import org.apache.doris.thrift.TMaxComputeBlockIdResult;
import org.apache.doris.thrift.TMySqlLoadAcquireTokenResult;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TNodeInfo;
import org.apache.doris.thrift.TNullableStringLiteral;
import org.apache.doris.thrift.TOlapTableIndexTablets;
import org.apache.doris.thrift.TOlapTablePartition;
import org.apache.doris.thrift.TOlapTableSink;
import org.apache.doris.thrift.TPartitionMeta;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineWorkloadGroup;
import org.apache.doris.thrift.TPrivilegeCtrl;
import org.apache.doris.thrift.TPrivilegeHier;
import org.apache.doris.thrift.TPrivilegeStatus;
import org.apache.doris.thrift.TPrivilegeType;
import org.apache.doris.thrift.TQueryStatsResult;
import org.apache.doris.thrift.TQueryType;
import org.apache.doris.thrift.TRecordFinishedLoadJobRequest;
import org.apache.doris.thrift.TRecordFinishedLoadJobResult;
import org.apache.doris.thrift.TReplacePartitionRequest;
import org.apache.doris.thrift.TReplacePartitionResult;
import org.apache.doris.thrift.TReplacePartitionsRequest;
import org.apache.doris.thrift.TReplacePartitionsResult;
import org.apache.doris.thrift.TReplicaInfo;
import org.apache.doris.thrift.TReportCommitTxnResultRequest;
import org.apache.doris.thrift.TReportExecStatusParams;
import org.apache.doris.thrift.TReportExecStatusResult;
import org.apache.doris.thrift.TReportRequest;
import org.apache.doris.thrift.TRestoreSnapshotRequest;
import org.apache.doris.thrift.TRestoreSnapshotResult;
import org.apache.doris.thrift.TRollbackTxnRequest;
import org.apache.doris.thrift.TRollbackTxnResult;
import org.apache.doris.thrift.TRoutineLoadJob;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TSchemaTableName;
import org.apache.doris.thrift.TShowProcessListRequest;
import org.apache.doris.thrift.TShowProcessListResult;
import org.apache.doris.thrift.TShowUserRequest;
import org.apache.doris.thrift.TShowUserResult;
import org.apache.doris.thrift.TShowVariableRequest;
import org.apache.doris.thrift.TShowVariableResult;
import org.apache.doris.thrift.TSnapshotLoaderReportRequest;
import org.apache.doris.thrift.TSnapshotType;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.thrift.TStreamLoadMultiTablePutResult;
import org.apache.doris.thrift.TStreamLoadPutRequest;
import org.apache.doris.thrift.TStreamLoadPutResult;
import org.apache.doris.thrift.TSubTxnInfo;
import org.apache.doris.thrift.TSyncCloudTabletStatsRequest;
import org.apache.doris.thrift.TSyncQueryColumns;
import org.apache.doris.thrift.TTableIndexQueryStats;
import org.apache.doris.thrift.TTableMetadataNameIds;
import org.apache.doris.thrift.TTableQueryStats;
import org.apache.doris.thrift.TTableRef;
import org.apache.doris.thrift.TTableStatus;
import org.apache.doris.thrift.TTabletLocation;
import org.apache.doris.thrift.TTxnParams;
import org.apache.doris.thrift.TUniqueId;
import org.apache.doris.thrift.TUpdateFollowerPartitionStatsCacheRequest;
import org.apache.doris.thrift.TUpdateFollowerStatsCacheRequest;
import org.apache.doris.thrift.TUpdatePlanStatsCacheRequest;
import org.apache.doris.thrift.TWaitingTxnStatusRequest;
import org.apache.doris.thrift.TWaitingTxnStatusResult;
import org.apache.doris.transaction.BeginTransactionException;
import org.apache.doris.transaction.SubTransactionState;
import org.apache.doris.transaction.TabletCommitInfo;
import org.apache.doris.transaction.Transaction;
import org.apache.doris.transaction.TransactionState;
import org.apache.doris.transaction.TransactionState.TxnCoordinator;
import org.apache.doris.transaction.TransactionState.TxnSourceType;
import org.apache.doris.transaction.TransactionStatus;
import org.apache.doris.transaction.TxnCommitAttachment;
import org.apache.doris.transaction.WriteBlockAllocatingTransaction;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import com.google.common.primitives.Ints;
import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.thrift.TException;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.ObjLongConsumer;
import java.util.stream.Collectors;

// Frontend service used to serve all request for this frontend through
// thrift protocol
public class FrontendServiceImpl implements FrontendService.Iface {
    private static final Logger LOG = LogManager.getLogger(FrontendServiceImpl.class);
    private static final CertificateRuntimeAuthService CERT_RUNTIME_AUTH_SERVICE =
            CertificateRuntimeAuthFactory.getInstance();

    private static final String NOT_MASTER_ERR_MSG = "FE is not master";

    private MasterImpl masterImpl;
    private ExecuteEnv exeEnv;
    // key is txn id,value is index of plan fragment instance, it's used by multi
    // table request plan
    private ConcurrentHashMap<Long, AtomicInteger> multiTableFragmentInstanceIdIndexMap =
            new ConcurrentHashMap<>(64);

    private final Map<TUniqueId, ConnectContext> proxyQueryIdToConnCtx =
            new ConcurrentHashMap<>(64);

    private static TNetworkAddress getMasterAddress() {
        Env env = Env.getCurrentEnv();
        String masterHost = env.getMasterHost();
        int masterRpcPort = env.getMasterRpcPort();
        return new TNetworkAddress(masterHost, masterRpcPort);
    }

    public FrontendServiceImpl(ExecuteEnv exeEnv) {
        masterImpl = new MasterImpl();
        this.exeEnv = exeEnv;
    }

    @Override
    public TConfirmUnusedRemoteFilesResult confirmUnusedRemoteFiles(TConfirmUnusedRemoteFilesRequest request)
            throws TException {
        TStatus status = checkMaster();
        if (status.getStatusCode() != TStatusCode.OK) {
            throw new TException(status.getErrorMsgs().get(0));
        }

        TConfirmUnusedRemoteFilesResult res = new TConfirmUnusedRemoteFilesResult();
        if (!request.isSetConfirmList()) {
            throw new TException("confirm_list in null");
        }
        request.getConfirmList().forEach(info -> {
            if (!info.isSetCooldownMetaId()) {
                LOG.warn("cooldown_meta_id is null");
                return;
            }
            TabletMeta tabletMeta = Env.getCurrentEnv().getTabletInvertedIndex().getTabletMeta(info.tablet_id);
            if (tabletMeta == null) {
                LOG.warn("tablet {} not found", info.tablet_id);
                return;
            }
            Tablet tablet;
            int replicaNum;
            try {
                OlapTable table = (OlapTable) Env.getCurrentInternalCatalog().getDbNullable(tabletMeta.getDbId())
                        .getTable(tabletMeta.getTableId())
                        .get();
                table.readLock();
                replicaNum = table.getPartitionInfo().getReplicaAllocation(tabletMeta.getPartitionId())
                        .getTotalReplicaNum();
                try {
                    tablet = table.getPartition(tabletMeta.getPartitionId()).getIndex(tabletMeta.getIndexId())
                            .getTablet(info.tablet_id);
                } finally {
                    table.readUnlock();
                }
            } catch (RuntimeException e) {
                LOG.warn("tablet {} not found", info.tablet_id);
                return;
            }
            // check cooldownReplicaId
            Pair<Long, Long> cooldownConf = tablet.getCooldownConf();
            if (cooldownConf.first != info.cooldown_replica_id) {
                LOG.info("cooldown replica id not match({} vs {}), tablet={}", cooldownConf.first,
                        info.cooldown_replica_id, info.tablet_id);
                return;
            }
            // check cooldownMetaId of all replicas are the same
            List<Replica> replicas = Env.getCurrentEnv().getTabletInvertedIndex().getReplicas(info.tablet_id);
            // FIXME(plat1ko): We only delete remote files when tablet is under a stable
            // state: enough replicas and
            // all replicas are alive. Are these conditions really sufficient or necessary?
            if (replicas.size() < replicaNum) {
                LOG.info("num replicas are not enough, tablet={}", info.tablet_id);
                return;
            }
            for (Replica replica : replicas) {
                if (!replica.isAlive()) {
                    LOG.info("replica is not alive, tablet={}, replica={}", info.tablet_id, replica.getId());
                    return;
                }
                if (replica.getCooldownTerm() != cooldownConf.second) {
                    LOG.info("replica's cooldown term not match({} vs {}), tablet={}", cooldownConf.second,
                            replica.getCooldownTerm(), info.tablet_id);
                    return;
                }
                if (!info.cooldown_meta_id.equals(replica.getCooldownMetaId())) {
                    LOG.info("cooldown meta id are not same, tablet={}", info.tablet_id);
                    return;
                }
            }
            res.addToConfirmedTablets(info.tablet_id);
        });

        if (res.isSetConfirmedTablets() && !res.getConfirmedTablets().isEmpty()) {
            if (Env.getCurrentEnv().isMaster()) {
                // ensure FE is real master
                Env.getCurrentEnv().getEditLog().logCooldownDelete(new CooldownDelete());
            } else {
                throw new TException("FE is not master");
            }
        }

        return res;
    }

    @Override
    public TGetDbsResult getDbNames(TGetDbsParams params) throws TException {
        return getDbNames(params, true);
    }

    /** Lists authorized databases with either MySQL display names or raw schema names. */
    public TGetDbsResult getDbNames(TGetDbsParams params, boolean useMysqlSchemaName) throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("get db request: {}", params);
        }
        TGetDbsResult result = new TGetDbsResult();

        List<String> dbNames = Lists.newArrayList();
        List<String> catalogNames = Lists.newArrayList();
        List<Long> dbIds = Lists.newArrayList();
        List<Long> catalogIds = Lists.newArrayList();

        PatternMatcher matcher;
        if (params.isSetPattern()) {
            try {
                matcher = PatternMatcher.createMysqlPattern(params.getPattern(),
                        CaseSensibility.DATABASE.getCaseSensibility());
            } catch (PatternMatcherException e) {
                throw new TException("Pattern is in bad format: " + params.getPattern());
            }
        } else {
            matcher = null;
        }

        Env env = Env.getCurrentEnv();
        List<CatalogIf> catalogIfs = Lists.newArrayList();
        // list all catalogs or the specified catalog.
        if (Strings.isNullOrEmpty(params.catalog)) {
            catalogIfs = env.getCatalogMgr().listCatalogs();
        } else {
            catalogIfs.add(env.getCatalogMgr()
                    .getCatalogOrException(params.catalog,
                            catalog -> new TException("Unknown catalog " + catalog)));
        }

        boolean includeDbIds = params.isIncludeDbIds();
        for (CatalogIf catalog : catalogIfs) {
            Collection<DatabaseIf> dbs = Collections.emptyList();
            List<String> names = Collections.emptyList();
            try {
                if (includeDbIds) {
                    dbs = catalog.getAllDbs();
                } else {
                    // SCHEMATA only needs names; loading every database churns the object cache on large catalogs.
                    names = catalog.getDbNames();
                }
            } catch (Exception e) {
                LOG.warn("failed to get database names for catalog {}", catalog.getName(), e);
                // Some external catalog may fail to get databases due to wrong connection info.
            }
            int dbCount = includeDbIds ? dbs.size() : names.size();
            if (LOG.isDebugEnabled()) {
                LOG.debug("get db size: {}, in catalog: {}", dbCount, catalog.getName());
            }
            if (dbCount == 0 && params.isSetGetNullCatalog() && params.get_null_catalog) {
                catalogNames.add(catalog.getName());
                dbNames.add("NULL");
                catalogIds.add(catalog.getId());
                if (includeDbIds) {
                    dbIds.add(-1L);
                }
                continue;
            }
            if (dbCount == 0) {
                continue;
            }
            UserIdentity currentUser;
            if (params.isSetCurrentUserIdent()) {
                currentUser = UserIdentity.fromThrift(params.current_user_ident);
            } else {
                currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
            }
            ObjLongConsumer<String> addDatabase = (dbName, dbId) -> {
                if (!env.getAccessManager()
                        .checkDbPriv(currentUser, catalog.getName(), dbName, PrivPredicate.SHOW)) {
                    return;
                }

                String schemaName = useMysqlSchemaName ? getMysqlTableSchema(catalog.getName(), dbName) : dbName;
                if (matcher != null && !matcher.match(schemaName)) {
                    return;
                }

                catalogNames.add(catalog.getName());
                dbNames.add(schemaName);
                catalogIds.add(catalog.getId());
                if (includeDbIds) {
                    dbIds.add(dbId);
                }
            };
            if (includeDbIds) {
                for (DatabaseIf db : dbs) {
                    addDatabase.accept(db.getFullName(), db.getId());
                }
            } else {
                for (String dbName : names) {
                    addDatabase.accept(dbName, -1L);
                }
            }
        }

        result.setDbs(dbNames);
        result.setCatalogs(catalogNames);
        result.setCatalogIds(catalogIds);
        if (includeDbIds) {
            result.setDbIds(dbIds);
        }
        return result;
    }

    private String getMysqlTableSchema(String ctl, String db) {
        return InfoSchemaDb.getMysqlTableSchema(ctl, db);
    }

    private String getDbNameFromMysqlTableSchema(String ctl, String db) {
        return InfoSchemaDb.getDbNameFromMysqlTableSchema(ctl, db);
    }

    @Override
    public TGetTablesResult getTableNames(TGetTablesParams params) throws TException {
        try {
            if (LOG.isDebugEnabled()) {
                LOG.debug("get table name request: {}", params);
            }
            TGetTablesResult result = new TGetTablesResult();
            List<String> tablesResult = Lists.newArrayList();
            result.setTables(tablesResult);
            PatternMatcher matcher = null;
            if (params.isSetPattern()) {
                try {
                    matcher = PatternMatcher.createMysqlPattern(params.getPattern(),
                            CaseSensibility.TABLE.getCaseSensibility());
                } catch (PatternMatcherException e) {
                    throw new TException("Pattern is in bad format: " + params.getPattern());
                }
            }

            // database privs should be checked in analysis phrase
            UserIdentity currentUser;
            if (params.isSetCurrentUserIdent()) {
                currentUser = UserIdentity.fromThrift(params.current_user_ident);
            } else {
                currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
            }
            String catalogName = Strings.isNullOrEmpty(params.catalog) ? InternalCatalog.INTERNAL_CATALOG_NAME
                    : params.catalog;
            String dbName = getDbNameFromMysqlTableSchema(catalogName, params.db);
            DatabaseIf<TableIf> db = Env.getCurrentEnv().getCatalogMgr()
                    .getCatalogOrException(catalogName, catalog -> new TException("Unknown catalog: " + catalog))
                    .getDbNullable(dbName);

            if (db != null) {
                Set<String> tableNames;
                try {
                    tableNames = db.getTableNamesOrEmptyWithLock();
                    for (String tableName : tableNames) {
                        if (LOG.isDebugEnabled()) {
                            LOG.debug("get table: {}, wait to check", tableName);
                        }
                        if (!Env.getCurrentEnv().getAccessManager()
                                .checkTblPriv(currentUser, catalogName, dbName, tableName,
                                        PrivPredicate.SHOW)) {
                            continue;
                        }
                        if (matcher != null && !matcher.match(tableName)) {
                            continue;
                        }
                        tablesResult.add(tableName);
                    }
                } catch (Exception e) {
                    LOG.warn("failed to get table names for db {} in catalog {}", params.db, catalogName, e);
                }
            }
            return result;
        } catch (Throwable e) {
            LOG.warn(e);
            throw e;
        }
    }

    @Override
    public TListTableStatusResult listTableStatus(TGetTablesParams params) throws TException {
        return listTableStatus(params, true);
    }

    /** Reads table metadata with either MySQL display names or raw schema names. */
    public TListTableStatusResult listTableStatus(TGetTablesParams params, boolean useMysqlSchemaName)
            throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("get list table request: {}", params);
        }
        TListTableStatusResult result = new TListTableStatusResult();
        List<TTableStatus> tablesResult = Lists.newArrayList();
        result.setTables(tablesResult);
        Set<String> requiredColumns = params.isSetRequiredColumns()
                ? params.getRequiredColumns().stream()
                        .map(column -> column.toUpperCase(Locale.ROOT))
                        .collect(Collectors.toSet())
                : null;
        PatternMatcher matcher = null;
        String specifiedTable = null;
        if (params.isSetPattern()) {
            try {
                matcher = PatternMatcher.createMysqlPattern(params.getPattern(),
                        CaseSensibility.TABLE.getCaseSensibility());
            } catch (PatternMatcherException e) {
                throw new TException("Pattern is in bad format " + params.getPattern());
            }
        }
        if (params.isSetTable()) {
            specifiedTable = params.getTable();
        }
        // database privs should be checked in analysis phrase

        UserIdentity currentUser;
        if (params.isSetCurrentUserIdent()) {
            currentUser = UserIdentity.fromThrift(params.current_user_ident);
        } else {
            currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
        }

        String catalogName = InternalCatalog.INTERNAL_CATALOG_NAME;
        if (params.isSetCatalog()) {
            catalogName = params.catalog;
        }
        String dbName = useMysqlSchemaName
                ? getDbNameFromMysqlTableSchema(catalogName, params.db) : params.db;
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogName);
        if (catalog != null) {
            DatabaseIf db = catalog.getDbNullable(dbName);
            if (db != null) {
                try {
                    List<TableIf> tables;
                    if (!params.isSetType() || params.getType() == null || params.getType().isEmpty()) {
                        tables = db.getTablesIgnoreException();
                    } else {
                        switch (params.getType()) {
                            case "VIEW":
                                tables = db.getViewsOrEmpty();
                                break;
                            default:
                                tables = db.getTablesIgnoreException();
                        }
                    }
                    for (TableIf table : tables) {
                        if (table.isTemporary()) {
                            continue;
                        }
                        if (!Env.getCurrentEnv().getAccessManager()
                                .checkTblPriv(currentUser, catalogName, dbName,
                                        table.getName(), PrivPredicate.SHOW)) {
                            continue;
                        }
                        if (matcher != null && !matcher.match(table.getName())) {
                            continue;
                        }
                        if (specifiedTable != null && !specifiedTable.equals(table.getName())) {
                            continue;
                        }
                        // For the follower node in cloud mode,
                        // when querying the information_schema table,
                        // the version needs to be updated.
                        // Otherwise, the version will always be the old value
                        // unless there is a query for the table in the follower node.
                        // UPDATE_TIME is the only status column that reads the partition versions
                        // (OlapTable.getUpdateTime() takes the partitions' visible version time), so a
                        // request that does not need it, such as Flight SQL GetTables asking for names
                        // and types, does not wait on the meta service.
                        if (!Env.getCurrentEnv().isMaster() && Config.isCloudMode()
                                && table instanceof OlapTable
                                && needTableStatusColumn(requiredColumns, "UPDATE_TIME")) {
                            OlapTable olapTable = (OlapTable) table;
                            List<CloudPartition> partitions = olapTable.getAllPartitions().stream()
                                    .filter(p -> p instanceof CloudPartition)
                                    .map(cloudPartition -> (CloudPartition) cloudPartition)
                                    .collect(Collectors.toList());
                            CloudPartition.getSnapshotVisibleVersion(partitions);
                        }
                        table.readLock();
                        try {
                            long lastCheckTime = table.getLastCheckTime() <= 0 ? 0 : table.getLastCheckTime();
                            TTableStatus status = new TTableStatus();
                            status.setName(table.getName());
                            status.setType(table.getMysqlType());
                            // TABLE_COMMENT is a required Thrift field, so it must always be
                            // set — but for some external tables (e.g. Iceberg since #64263)
                            // getComment() loads the full table metadata from the remote
                            // catalog. Only pay that lookup when the scan actually projects
                            // TABLE_COMMENT, same as the other pruned status columns.
                            status.setComment(needTableStatusColumn(requiredColumns, "TABLE_COMMENT")
                                    ? table.getComment()
                                    : "");
                            if (needTableStatusColumn(requiredColumns, "ENGINE")) {
                                status.setEngine(table.getEngine());
                            }
                            if (needTableStatusColumn(requiredColumns, "CREATE_TIME")) {
                                status.setCreateTime(table.getCreateTime());
                            }
                            if (needTableStatusColumn(requiredColumns, "LAST_CHECK_TIME")
                                    || needTableStatusColumn(requiredColumns, "CHECK_TIME")) {
                                status.setLastCheckTime(lastCheckTime / 1000);
                            }
                            if (needTableStatusColumn(requiredColumns, "UPDATE_TIME")) {
                                status.setUpdateTime(table.getUpdateTime() / 1000);
                            }
                            if (needTableStatusColumn(requiredColumns, "CHECK_TIME")) {
                                status.setCheckTime(lastCheckTime / 1000);
                            }
                            if (needTableStatusColumn(requiredColumns, "TABLE_COLLATION")) {
                                status.setCollation("utf-8");
                            }
                            TableIf.TableStatusStats tableStatusStats =
                                    needTableStatusStats(requiredColumns) ? table.getTableStatusStats() : null;
                            if (needTableStatusColumn(requiredColumns, "TABLE_ROWS")) {
                                status.setRows(tableStatusStats.getRows());
                            }
                            if (needTableStatusColumn(requiredColumns, "DATA_LENGTH")) {
                                status.setDataLength(tableStatusStats.getDataLength());
                            }
                            if (needTableStatusColumn(requiredColumns, "AVG_ROW_LENGTH")) {
                                status.setAvgRowLength(tableStatusStats.getAvgRowLength());
                            }
                            if (needTableStatusColumn(requiredColumns, "INDEX_LENGTH")) {
                                status.setIndexLength(tableStatusStats.getIndexLength());
                            }
                            if (table instanceof View) {
                                status.setDdlSql(((View) table).getInlineViewDef());
                            }
                            tablesResult.add(status);
                        } finally {
                            table.readUnlock();
                        }
                    }
                } catch (Exception e) {
                    LOG.warn("failed to get tables for db {} in catalog {}", db.getFullName(), catalogName, e);
                }
            }
        }
        return result;
    }

    private static boolean needTableStatusColumn(Set<String> requiredColumns, String columnName) {
        return requiredColumns == null || requiredColumns.contains(columnName);
    }

    private static boolean needTableStatusStats(Set<String> requiredColumns) {
        return needTableStatusColumn(requiredColumns, "TABLE_ROWS")
                || needTableStatusColumn(requiredColumns, "DATA_LENGTH")
                || needTableStatusColumn(requiredColumns, "AVG_ROW_LENGTH")
                || needTableStatusColumn(requiredColumns, "INDEX_LENGTH");
    }

    public TListTableMetadataNameIdsResult listTableMetadataNameIds(TGetTablesParams params) throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("get list simple table request: {}", params);
        }

        TListTableMetadataNameIdsResult result = new TListTableMetadataNameIdsResult();
        List<TTableMetadataNameIds> tablesResult = Lists.newArrayList();
        result.setTables(tablesResult);

        UserIdentity currentUser;
        if (params.isSetCurrentUserIdent()) {
            currentUser = UserIdentity.fromThrift(params.current_user_ident);
        } else {
            currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
        }

        String catalogName;
        if (params.isSetCatalog()) {
            catalogName = params.catalog;
        } else {
            catalogName = InternalCatalog.INTERNAL_CATALOG_NAME;
        }

        PatternMatcher matcher = null;
        if (params.isSetPattern()) {
            try {
                matcher = PatternMatcher.createMysqlPattern(params.getPattern(),
                        CaseSensibility.TABLE.getCaseSensibility());
            } catch (PatternMatcherException e) {
                throw new TException("Pattern is in bad format " + params.getPattern());
            }
        }
        PatternMatcher finalMatcher = matcher;

        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<?> future = executor.submit(() -> {

            CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogName);
            if (catalog != null) {
                String dbName = getDbNameFromMysqlTableSchema(catalogName, params.db);
                DatabaseIf db = catalog.getDbNullable(dbName);
                if (db != null) {
                    List<TableIf> tables = db.getTables();
                    for (TableIf table : tables) {
                        if (!Env.getCurrentEnv().getAccessManager().checkTblPriv(currentUser, catalogName, dbName,
                                table.getName(), PrivPredicate.SHOW)) {
                            continue;
                        }
                        table.readLock();
                        try {
                            if (finalMatcher != null && !finalMatcher.match(table.getName())) {
                                continue;
                            }
                            TTableMetadataNameIds status = new TTableMetadataNameIds();
                            status.setName(table.getName());
                            status.setId(table.getId());

                            tablesResult.add(status);
                        } finally {
                            table.readUnlock();
                        }
                    }
                }
            }
        });
        try {
            if (catalogName.equals(InternalCatalog.INTERNAL_CATALOG_NAME)) {
                future.get();
            } else {
                future.get(Config.query_metadata_name_ids_timeout, TimeUnit.SECONDS);
            }
        } catch (TimeoutException e) {
            future.cancel(true);
            LOG.info("From catalog:{},db:{} get tables timeout.", catalogName, params.db);
        } catch (InterruptedException | ExecutionException e) {
            future.cancel(true);
        } finally {
            executor.shutdown();
        }
        return result;
    }

    @Override
    public TListPrivilegesResult listTablePrivilegeStatus(TGetTablesParams params) throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("get list table privileges request: {}", params);
        }
        TListPrivilegesResult result = new TListPrivilegesResult();
        List<TPrivilegeStatus> tblPrivResult = Lists.newArrayList();
        result.setPrivileges(tblPrivResult);

        UserIdentity currentUser = null;
        if (params.isSetCurrentUserIdent()) {
            currentUser = UserIdentity.fromThrift(params.current_user_ident);
        } else {
            currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
        }
        Env.getCurrentEnv().getAuth().getTablePrivStatus(tblPrivResult, currentUser);
        return result;
    }

    @Override
    public TListPrivilegesResult listSchemaPrivilegeStatus(TGetTablesParams params) throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("get list schema privileges request: {}", params);
        }
        TListPrivilegesResult result = new TListPrivilegesResult();
        List<TPrivilegeStatus> tblPrivResult = Lists.newArrayList();
        result.setPrivileges(tblPrivResult);

        UserIdentity currentUser = null;
        if (params.isSetCurrentUserIdent()) {
            currentUser = UserIdentity.fromThrift(params.current_user_ident);
        } else {
            currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
        }
        Env.getCurrentEnv().getAuth().getSchemaPrivStatus(tblPrivResult, currentUser);
        return result;
    }

    @Override
    public TListPrivilegesResult listUserPrivilegeStatus(TGetTablesParams params) throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("get list user privileges request: {}", params);
        }
        TListPrivilegesResult result = new TListPrivilegesResult();
        List<TPrivilegeStatus> userPrivResult = Lists.newArrayList();
        result.setPrivileges(userPrivResult);

        UserIdentity currentUser = null;
        if (params.isSetCurrentUserIdent()) {
            currentUser = UserIdentity.fromThrift(params.current_user_ident);
        } else {
            currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
        }
        Env.getCurrentEnv().getAuth().getGlobalPrivStatus(userPrivResult, currentUser);
        return result;
    }

    @Override
    public TDescribeTablesResult describeTables(TDescribeTablesParams params) throws TException {
        return describeTables(params, true);
    }

    /** Reads table metadata with either MySQL display names or raw schema names. */
    public TDescribeTablesResult describeTables(TDescribeTablesParams params, boolean useMysqlSchemaName)
            throws TException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("get desc tables request: {}", params);
        }
        TDescribeTablesResult result = new TDescribeTablesResult();
        List<TColumnDef> columns = Lists.newArrayList();
        List<Integer> tablesOffset = Lists.newArrayList();
        List<String> tables = params.getTablesName();
        result.setColumns(columns);
        result.setTablesOffset(tablesOffset);

        // database privs should be checked in analysis phrase
        UserIdentity currentUser = null;
        if (params.isSetCurrentUserIdent()) {
            currentUser = UserIdentity.fromThrift(params.current_user_ident);
        } else {
            currentUser = UserIdentity.createAnalyzedUserIdentWithIp(params.user, params.user_ip);
        }
        String dbName = useMysqlSchemaName
                ? getDbNameFromMysqlTableSchema(params.catalog, params.db) : params.db;
        for (String tableName : tables) {
            if (!Env.getCurrentEnv().getAccessManager()
                    .checkTblPriv(currentUser, params.catalog, dbName, tableName, PrivPredicate.SHOW)) {
                return result;
            }
        }

        String catalogName = Strings.isNullOrEmpty(params.catalog) ? InternalCatalog.INTERNAL_CATALOG_NAME
                : params.catalog;
        DatabaseIf<TableIf> db = Env.getCurrentEnv().getCatalogMgr()
                .getCatalogOrException(catalogName, catalog -> new TException("Unknown catalog " + catalog))
                .getDbNullable(dbName);
        if (db != null) {
            String skipTable = DebugPointUtil.getDebugParamOrDefault(
                    "FE.describeTables.skipTable", "value", "");
            for (String tableName : tables) {
                TableIf table = db.getTableNullableIfException(tableName);
                if (!skipTable.isEmpty() && tableName.equals(skipTable)) {
                    table = null;
                }
                if (table != null && !table.isTemporary()) {
                    table.readLock();
                    try {
                        // MySQL marks a column PRI, UNI or MUL depending on the kind of index it
                        // leads. Doris used to report its table model here instead, which meant
                        // values such as AGG and DUP that no MySQL client knows what to do with.
                        Map<String, String> columnKeys = params.isMysqlCompatibleIndexMetadata()
                                ? TableKeyMeta.buildColumnKeys(table) : Collections.emptyMap();
                        List<Column> baseSchema = table.getBaseSchemaForDisplayOrEmpty();
                        for (Column column : baseSchema) {
                            final TColumnDesc desc = getColumnDesc(column);
                            final TColumnDef colDef = new TColumnDef(desc);
                            final String comment = column.getComment();
                            if (comment != null) {
                                if (Config.column_comment_length_limit > 0
                                        && comment.length() > Config.column_comment_length_limit) {
                                    colDef.setComment(comment.substring(0, Config.column_comment_length_limit));
                                } else {
                                    colDef.setComment(comment);
                                }
                            }
                            if (params.isMysqlCompatibleIndexMetadata()) {
                                String columnKey = columnKeys.get(column.getName());
                                if (columnKey != null) {
                                    desc.setColumnKey(columnKey);
                                }
                            } else if (column.isKey() && table instanceof OlapTable) {
                                desc.setColumnKey(((OlapTable) table).getKeysType().toMetadata());
                            }
                            columns.add(colDef);
                        }
                    } finally {
                        table.readUnlock();
                    }
                }
                // every requested table should have an offset, even if the table is missing,
                // otherwise the BE can not map columns to the correct table name.
                tablesOffset.add(columns.size());
            }
        }
        return result;
    }

    private TColumnDesc getColumnDesc(Column column) {
        final TColumnDesc desc = new TColumnDesc(column.getName(), column.getDataType().toThrift());
        final Integer precision = column.getOriginType().getPrecision();
        if (precision != null) {
            desc.setColumnPrecision(precision);
        }
        final Integer columnLength = column.getOriginType().getColumnSize();
        if (columnLength != null) {
            desc.setColumnLength(columnLength);
        }
        final Integer decimalDigits = column.getOriginType().getDecimalDigits();
        if (decimalDigits != null) {
            desc.setColumnScale(decimalDigits);
        }
        desc.setIsAllowNull(column.isAllowNull());
        if (CollectionUtils.isNotEmpty(column.getChildren())) {
            ArrayList<TColumnDesc> children = new ArrayList<>();
            for (Column child : column.getChildren()) {
                children.add(getColumnDesc(child));
            }
            desc.setChildren(children);
        }
        String defaultValue = column.getDefaultValue();
        if (defaultValue != null) {
            desc.setDefaultValue(defaultValue);
        }
        return desc;
    }

    @Override
    public TShowVariableResult showVariables(TShowVariableRequest params) throws TException {
        TShowVariableResult result = new TShowVariableResult();
        List<List<String>> vars = Lists.newArrayList();
        result.setVariables(vars);
        // Find connect
        ConnectContext ctx = exeEnv.getScheduler().getContext((int) params.getThreadId());
        if (ctx == null) {
            return result;
        }
        // SHOW VARIABLES can be evaluated through an internal schema query. Planning that
        // internal query may call setVarOnce() and temporarily change the live session
        // variable (for example disable_join_reorder). Cloning alone is not enough,
        // because the clone would keep both the temporary value and its recorded origin.
        // Revert only the clone so Changed reflects user-visible session settings,
        // while the real session remains untouched.
        SessionVariable sessionVariable = VariableMgr.cloneSessionVariable(ctx.getSessionVariable());
        try {
            VariableMgr.revertSessionValue(sessionVariable);
        } catch (DdlException e) {
            throw new TException(e);
        }
        vars = VariableMgr.dump(SetType.fromThrift(params.getVarType()), sessionVariable, null);
        result.setVariables(vars);
        return result;
    }

    @Override
    public TReportExecStatusResult reportExecStatus(TReportExecStatusParams params) throws TException {
        return QeProcessorImpl.INSTANCE.reportExecStatus(params, getClientAddr());
    }

    @Override
    public TStatus cancelFlightQuery(TUniqueId resultId) throws TException {
        return FlightSqlQueryCancellation.INSTANCE.cancel(resultId);
    }

    @Override
    public TFetchSplitBatchResult fetchSplitBatch(TFetchSplitBatchRequest request) throws TException {
        TFetchSplitBatchResult result = new TFetchSplitBatchResult();
        // Source ids restart from zero with the FE. An old query must not drain a new query's
        // same-numbered source after reconnecting; absent/zero UUIDs preserve legacy callers.
        if (request.isSetFeProcessUuid() && request.getFeProcessUuid() != 0
                && request.getFeProcessUuid() != exeEnv.getProcessUUID()) {
            result.status = new TStatus(TStatusCode.NOT_FOUND);
            result.status.addToErrorMsgs("Split source belongs to a different frontend process");
            return result;
        }
        SplitSource splitSource =
                Env.getCurrentEnv().getSplitSourceManager().getSplitSource(request.getSplitSourceId());
        if (splitSource == null) {
            // Return a structured error status instead of throwing a bare TException, so the BE
            // receives a well-formed error (with a non-empty message) through the normal result
            // path. Throwing here surfaces as a thrift transport exception on the BE side and,
            // on the Arrow Flight path, may feed an empty/invalid error string into the gRPC
            // status conversion. See https://github.com/apache/doris/issues/62259
            LOG.warn("split source {} is released", request.getSplitSourceId());
            result.status = new TStatus(TStatusCode.NOT_FOUND);
            result.status.addToErrorMsgs("Split source " + request.getSplitSourceId() + " is released");
            return result;
        }
        try {
            List<TScanRangeLocations> locations = splitSource.getNextBatch(request.getMaxNumSplits());
            result.setSplits(locations);
            result.status = new TStatus(TStatusCode.OK);
            return result;
        } catch (SplitSource.SplitPendingException e) {
            // The backend will retry; an empty OK batch would incorrectly mean EOF.
            result.status = new TStatus(TStatusCode.INCOMPLETE);
            return result;
        } catch (Exception e) {
            LOG.warn("failed to fetch split batch with source id {}", request.getSplitSourceId(), e);
            result.status = new TStatus(TStatusCode.INTERNAL_ERROR);
            result.status.addToErrorMsgs(e.getMessage());
        }
        return result;
    }

    @Override
    public TStatus updatePartitionStatsCache(TUpdateFollowerPartitionStatsCacheRequest request) {
        UpdatePartitionStatsTarget target = GsonUtils.GSON.fromJson(request.key, UpdatePartitionStatsTarget.class);
        AnalysisManager analysisManager = Env.getCurrentEnv().getAnalysisManager();
        analysisManager.updateLocalPartitionStatsCache(target.catalogId, target.dbId, target.tableId,
                target.indexId, target.partitions, target.columnName);
        return new TStatus(TStatusCode.OK);
    }

    @Override
    public TMasterResult finishTask(TFinishTaskRequest request) throws TException {
        TStatus status = checkMaster();
        if (status.getStatusCode() != TStatusCode.OK) {
            return new TMasterResult().setStatus(status);
        }
        return masterImpl.finishTask(request);
    }

    @Override
    public TMasterResult report(TReportRequest request) throws TException {
        TStatus status = checkMaster();
        if (status.getStatusCode() != TStatusCode.OK) {
            return new TMasterResult().setStatus(status);
        }
        return masterImpl.report(request);
    }

    // This interface is used for keeping backward compatible
    @Override
    public TFetchResourceResult fetchResource() throws TException {
        throw new TException("not supported");
    }

    @Override
    public TMasterOpResult forward(TMasterOpRequest params) throws TException {
        Frontend requester = validateForwardRequester(params);
        TMasterOpResult shortcut = handleForwardShortcut(params);
        if (shortcut != null) {
            return shortcut;
        }
        logForwardRequest(params);
        ConnectContext context = createForwardContext(params, requester);
        // createForwardContext() always builds a MySQL proxy context: the master replays the
        // forwarded statement over a ProxyMysqlChannel and hands the packets back to the
        // origin FE, whatever protocol the client is speaking there.
        ConnectProcessor processor = new MysqlConnectProcessor(context);
        Runnable clearCallback = registerProxyQuery(params, context);
        try {
            return executeForward(params, context, processor);
        } finally {
            ConnectContext.remove();
            clearCallback.run();
        }
    }

    private Frontend validateForwardRequester(TMasterOpRequest params) throws TException {
        Frontend fe = Env.getCurrentEnv().checkFeExist(params.getClientNodeHost(), params.getClientNodePort());
        if (fe != null) {
            return fe;
        }
        LOG.warn("reject request from invalid host. client: {}", params.getClientNodeHost());
        throw new TException("request from invalid host was rejected.");
    }

    private TMasterOpResult handleForwardShortcut(TMasterOpRequest params) throws TException {
        if (params.isSetGroupCommitInfo() && params.getGroupCommitInfo().isCheckTableBlocked()) {
            return checkGroupCommitTable(params);
        }
        if (params.isSyncJournalOnly()) {
            return createForwardResultWithJournalSync();
        }
        if (params.getGroupCommitInfo() != null && params.getGroupCommitInfo().isGetGroupCommitLoadBeId()) {
            return handleGroupCommitLoadBeId(params.getGroupCommitInfo());
        }
        if (params.getGroupCommitInfo() != null && params.getGroupCommitInfo().isUpdateLoadData()) {
            Env.getCurrentEnv().getGroupCommitManager()
                    .updateLoadData(params.getGroupCommitInfo().tableId, params.getGroupCommitInfo().receiveData);
            return createForwardResultWithoutJournalSync();
        }
        if (!params.isSetCancelQeury() || !params.isCancelQeury()) {
            return null;
        }
        return handleForwardCancel(params);
    }

    private TMasterOpResult checkGroupCommitTable(TMasterOpRequest params) throws TException {
        Env env = Env.getCurrentEnv();
        if (!env.isMaster()) {
            throw new TException("Group Commit journal progress check requires the current master");
        }
        String tableName = params.getGroupCommitInfo().getTableName();
        if (Strings.isNullOrEmpty(tableName)) {
            return createForwardResultWithJournalSync().setStatusCode(TStatusCode.ANALYSIS_ERROR.getValue())
                    .setErrMessage("Group Commit block check requires a table name");
        }
        Database db = env.getInternalCatalog().getDbNullable(params.getDb());
        if (db == null) {
            // Match StreamLoadHandler's missing-database status when planning on a follower.
            return createForwardResultWithJournalSync()
                    .setStatusCode(TStatusCode.ANALYSIS_ERROR.getValue())
                    .setErrMessage("unknown database, database=" + params.getDb());
        }
        TMasterOpResult result = createForwardResultWithoutJournalSync();
        try {
            OlapTable table = (OlapTable) db.getTableOrMetaException(tableName, TableType.OLAP);
            if (table.isDropped) {
                throw new MetaNotFoundException("Group Commit table was dropped: " + table.getName());
            }
            if (env.getGroupCommitManager().isBlock(table.getId())) {
                result.setStatusCode(TStatusCode.ANALYSIS_ERROR.getValue());
                result.setErrMessage("insert table " + table.getId() + GroupCommitPlanner.SCHEMA_CHANGE);
            } else {
                result.setStatusCode(TStatusCode.OK.getValue());
            }
        } catch (MetaNotFoundException e) {
            result.setStatusCode(TStatusCode.NOT_FOUND.getValue());
            result.setErrMessage(e.getDetailMessage());
        }
        // Even a blocked or missing table needs a replay position for the follower's LOAD check.
        result.setMaxJournalId(env.getMaxJournalId());
        return result;
    }

    private TMasterOpResult createForwardResultWithJournalSync() {
        TMasterOpResult result = new TMasterOpResult();
        result.setMaxJournalId(Env.getCurrentEnv().getMaxJournalId());
        result.setPacket("".getBytes());
        return result;
    }

    private TMasterOpResult createForwardResultWithoutJournalSync() {
        TMasterOpResult result = new TMasterOpResult();
        // Group commit shortcuts update master memory without producing a journal id. Say so explicitly
        // instead of relying on the default value of the required maxJournalId field.
        result.setMaxJournalId(0L);
        result.setPacket("".getBytes());
        return result;
    }

    private TMasterOpResult handleGroupCommitLoadBeId(TGroupCommitInfo info) throws TException {
        TMasterOpResult result = createForwardResultWithoutJournalSync();
        try {
            result.setGroupCommitLoadBeId(Env.getCurrentEnv().getGroupCommitManager()
                    .selectBackendForGroupCommitInternal(info.groupCommitLoadTableId, info.cluster,
                            forwardedGroupCommitLoadSelectionHint(info)));
        } catch (LoadException | DdlException e) {
            LOG.warn("failed to select backend for forwarded group commit load, tableId={}, cluster={}",
                    info.groupCommitLoadTableId, info.cluster, e);
            // Callers without the result-error capability interpret an unset backend id as 0.
            if (!info.isSetSupportsSelectionErrorResult() || !info.isSupportsSelectionErrorResult()) {
                throw new TException(e.getMessage() == null ? e.toString() : e.getMessage());
            }
            result.setStatusCode(1);
            result.setErrMessage(e.getMessage() == null ? e.toString() : e.getMessage());
        }
        return result;
    }

    static BackendSelection.SelectionHint forwardedGroupCommitLoadSelectionHint(TGroupCommitInfo info) {
        if (!info.isSetLoadSelectionPreferredKey() || !info.isSetLoadSelectionMode()) {
            return null;
        }
        return BackendSelectionManager.getForwardedLoadSelectionHint(
                info.getLoadSelectionPreferredKey(), info.getLoadSelectionMode());
    }

    private TMasterOpResult handleForwardCancel(TMasterOpRequest params) throws TException {
        if (!params.isSetQueryId()) {
            throw new TException("a query id is needed to cancel a query");
        }
        ConnectContext context = proxyQueryIdToConnCtx.get(params.getQueryId());
        if (context != null) {
            context.cancelQuery(new Status(TStatusCode.CANCELLED, "cancel query by forward request."));
        }
        TMasterOpResult result = createForwardResultWithJournalSync();
        result.setStatusCode(0);
        return result;
    }

    private void logForwardRequest(TMasterOpRequest params) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive forwarded stmt {} from FE: {}", params.getStmtId(), params.getClientNodeHost());
        }
    }

    private ConnectContext createForwardContext(TMasterOpRequest params, Frontend requester) {
        ConnectContext context = ConnectContext.forMysqlProxy(params.getSessionId());
        // Set current connected FE to the client address, so that we can know where
        // this request come from.
        context.setCurrentConnectedFEIp(params.getClientNodeHost());
        context.setConnectingFeLocalResourceGroup(params.isSetConnectingFeLocalResourceGroup()
                ? params.getConnectingFeLocalResourceGroup() : requester.getLocalResourceGroup());
        if (Config.isCloudMode() && !Strings.isNullOrEmpty(params.getCloudCluster())) {
            context.setCloudCluster(params.getCloudCluster());
        }
        return context;
    }

    private Runnable registerProxyQuery(TMasterOpRequest params, ConnectContext context) {
        if (!params.isSetQueryId()) {
            return () -> {};
        }
        proxyQueryIdToConnCtx.put(params.getQueryId(), context);
        return () -> proxyQueryIdToConnCtx.remove(params.getQueryId());
    }

    private TMasterOpResult executeForward(TMasterOpRequest params, ConnectContext context,
            ConnectProcessor processor) throws TException {
        TMasterOpResult result = processor.proxyExecute(params);
        if (QueryState.MysqlStateType.ERR.name().equalsIgnoreCase(result.getStatus())) {
            context.getState().setError(result.getStatus());
            return result;
        }
        context.getState().setOk();
        return result;
    }

    private List<String> getTableNames(String dbName, List<Long> tableIds) throws UserException {
        final String fullDbName = dbName;
        Database db = Env.getCurrentInternalCatalog().getDbNullable(fullDbName);
        if (db == null) {
            throw new UserException(String.format("can't find db named: %s", dbName));
        }
        List<String> tableNames = Lists.newArrayList();
        for (Long id : tableIds) {
            Table table = db.getTableNullable(id);
            if (table == null) {
                throw new UserException(String.format("can't find table id: %d in db: %s", id, dbName));
            }
            tableNames.add(table.getName());
        }

        return tableNames;
    }

    private UserIdentity checkSingleTablePasswordAndPrivs(String user, String passwd, String db, String tbl,
            String clientIp, PrivPredicate predicate) throws AuthenticationException {
        return checkPasswordAndPrivs(user, passwd, db, Lists.newArrayList(tbl), clientIp, predicate);
    }

    private UserIdentity checkSingleTablePasswordAndPrivs(String user, String passwd, String db, String tbl,
            String clientIp, PrivPredicate predicate, ForwardedCertificateInfo certInfo)
            throws AuthenticationException {
        return checkPasswordAndPrivs(user, passwd, db, Lists.newArrayList(tbl), clientIp, predicate, certInfo);
    }

    private UserIdentity checkDbPasswordAndPrivs(String user, String passwd, String db, String clientIp,
            PrivPredicate predicate) throws AuthenticationException {
        return checkPasswordAndPrivs(user, passwd, db, null, clientIp, predicate);
    }

    private UserIdentity checkDbPasswordAndPrivs(String user, String passwd, String db, String clientIp,
            PrivPredicate predicate, ForwardedCertificateInfo certInfo) throws AuthenticationException {
        return checkPasswordAndPrivs(user, passwd, db, null, clientIp, predicate, certInfo);
    }

    private UserIdentity checkPasswordAndPrivs(String user, String passwd, String db, List<String> tables,
            String clientIp, PrivPredicate predicate) throws AuthenticationException {
        return checkPasswordAndPrivs(user, passwd, db, tables, clientIp, predicate, null);
    }

    private UserIdentity checkPasswordAndPrivs(String user, String passwd, String db, List<String> tables,
            String clientIp, PrivPredicate predicate, ForwardedCertificateInfo certInfo)
            throws AuthenticationException {

        final String fullUserName = user;
        final String fullDbName = db;
        UserIdentity currentUser = resolveForwardedAuthUserIdentity(fullUserName, passwd, clientIp, certInfo);
        if (tables == null || tables.isEmpty()) {
            if (!Env.getCurrentEnv().getAccessManager()
                    .checkDbPriv(currentUser, InternalCatalog.INTERNAL_CATALOG_NAME, fullDbName, predicate)) {
                throw new AuthenticationException(
                        "Access denied; you need (at least one of) the (" + predicate.toString()
                                + ") privilege(s) for this operation");
            }
            return currentUser;
        }

        for (String tbl : tables) {
            if (!Env.getCurrentEnv().getAccessManager()
                    .checkTblPriv(currentUser, InternalCatalog.INTERNAL_CATALOG_NAME, fullDbName, tbl,
                            predicate)) {
                throw new AuthenticationException(
                        "Access denied; you need (at least one of) the (" + predicate.toString()
                                + ") privilege(s) for this operation");
            }
        }
        return currentUser;
    }

    private UserIdentity resolveForwardedAuthUserIdentity(String fullUserName, String passwd, String clientIp,
            ForwardedCertificateInfo certInfo) throws AuthenticationException {

        if (Env.getCurrentEnv().getAuth().getAuthenticationBinding(fullUserName, clientIp) != null) {
            throw new AuthenticationException("Authentication-bound users must authenticate through their integration");
        }
        CertificateAuthDecision certDecision = StreamLoadCertificateAuthHelper.authenticateForwarded(
                CERT_RUNTIME_AUTH_SERVICE, fullUserName, clientIp, certInfo);
        if (certDecision.isReject()) {
            throw new AuthenticationException(certDecision.getErrorMessage() == null
                    ? "TLS certificate verification failed"
                    : certDecision.getErrorMessage());
        }
        if (certDecision.shouldSkipPasswordVerification()
                && !Env.getCurrentEnv().getAuth().isAuthenticationBound(certDecision.getUserIdentity())) {
            Env.getCurrentEnv().getAuth().checkBootstrapAuthentication(
                    certDecision.getUserIdentity(), clientIp, AuthenticationProtocol.OTHER);
            return certDecision.getUserIdentity();
        }

        List<UserIdentity> currentUser = Lists.newArrayList();
        if (certDecision.isVerified()) {
            Env.getCurrentEnv().getAuth().checkPlainPasswordForUserIdentity(
                    certDecision.getUserIdentity(), passwd, currentUser);
        } else {
            Env.getCurrentEnv().getAuth().checkPlainPassword(fullUserName, clientIp, passwd, currentUser);
        }
        Preconditions.checkState(currentUser.size() == 1);
        return currentUser.get(0);
    }

    private ForwardedCertificateInfo toForwardedCertificateInfo(TCertBasedAuth certAuth) {
        return StreamLoadCertificateAuthHelper.fromThrift(certAuth);
    }

    private void checkPassword(String user, String passwd, String clientIp)
            throws AuthenticationException {
        final String fullUserName = user;
        List<UserIdentity> currentUser = Lists.newArrayList();
        Env.getCurrentEnv().getAuth().checkPlainPassword(fullUserName, clientIp, passwd, currentUser);
        Preconditions.checkState(currentUser.size() == 1);
    }

    @Override
    public TLoadTxnBeginResult loadTxnBegin(TLoadTxnBeginRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn begin request: {}, backend: {}", ThriftLogHelper.requestForLog(request), clientAddr);
        }
        if (request.isSetCertBasedAuth()) {
            TCertBasedAuth certAuth = request.getCertBasedAuth();
            LOG.info("loadTxnBegin forwarded cert auth: san={}, subject={}, issuer={}",
                    certAuth.isSetSan() ? certAuth.getSan() : "",
                    certAuth.isSetSubject() ? certAuth.getSubject() : "",
                    certAuth.isSetIssuer() ? certAuth.getIssuer() : "");
        } else {
            LOG.info("loadTxnBegin forwarded cert auth: absent");
        }

        TLoadTxnBeginResult result = new TLoadTxnBeginResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            TLoadTxnBeginResult tmpRes = loadTxnBeginImpl(request, clientAddr);
            if (tmpRes.isSetTableGroupCommitMode()) {
                // if use table group commit mode, just return the mode info, no need to begin txn
                result.setTableGroupCommitMode(tmpRes.getTableGroupCommitMode()).setDbId(tmpRes.getDbId());
            } else {
                result.setTxnId(tmpRes.getTxnId()).setDbId(tmpRes.getDbId());
            }
        } catch (DuplicatedRequestException e) {
            // this is a duplicate request, just return previous txn id
            LOG.warn("duplicate request for stream load. request id: {}, txn: {}", e.getDuplicatedRequestId(),
                    e.getTxnId());
            result.setTxnId(e.getTxnId());
        } catch (LabelAlreadyUsedException e) {
            status.setStatusCode(TStatusCode.LABEL_ALREADY_EXISTS);
            status.addToErrorMsgs(e.getMessage());
            result.setJobStatus(e.getJobStatus());
        } catch (MetaNotFoundException e) {
            LOG.warn("failed to begin", e);
            status.setStatusCode(TStatusCode.NOT_FOUND);
            status.addToErrorMsgs(e.getMessage());
        } catch (UserException e) {
            LOG.warn("failed to begin: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    private TLoadTxnBeginResult loadTxnBeginImpl(TLoadTxnBeginRequest request, String clientIp) throws UserException {
        if (Strings.isNullOrEmpty(request.getToken())) {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTbl(), request.getUserIp(), PrivPredicate.LOAD,
                    toForwardedCertificateInfo(request.getCertBasedAuth()));
        } else {
            if (!checkToken(request.getToken())) {
                throw new AuthenticationException("Invalid token");
            }
        }

        // check label
        if (Strings.isNullOrEmpty(request.getLabel())) {
            throw new UserException("empty label in begin request");
        }
        // check database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db = env.getInternalCatalog().getDbNullable(fullDbName);
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new MetaNotFoundException("unknown database, database=" + dbName);
        }

        OlapTable table = (OlapTable) db.getTableOrMetaException(request.tbl, TableType.OLAP);
        // check if use table group_commit_mode property
        if (request.isUseTableGroupCommitMode()) {
            String tableGroupCommitMode = table.getGroupCommitMode();
            if (tableGroupCommitMode != null && !tableGroupCommitMode.equalsIgnoreCase(
                    PropertyAnalyzer.GROUP_COMMIT_MODE_OFF)) {
                TLoadTxnBeginResult result = new TLoadTxnBeginResult();
                result.setTableGroupCommitMode(tableGroupCommitMode).setDbId(db.getId());
                return result;
            }
        }
        // begin
        long timeoutSecond = request.isSetTimeout() ? request.getTimeout() : Config.stream_load_default_timeout_second;
        Backend backend = Env.getCurrentSystemInfo().getBackend(request.getBackendId());
        long startTime = backend != null ? backend.getLastStartTime() : 0;
        TxnCoordinator txnCoord = new TxnCoordinator(TxnSourceType.BE, request.getBackendId(), clientIp, startTime);
        if (request.isSetToken()) {
            txnCoord.isFromInternal = true;
        }
        long txnId;
        if (request.isSetTxnInsertSchemaVersions()) {
            if (!request.isSetTableId() || request.getTableId() != table.getId()) {
                throw new AnalysisException("Target table changed before transaction begin");
            }
            txnId = Env.getCurrentGlobalTransactionMgr().beginTransactionForValues(
                    db.getId(), table.getId(), request.getLabel(), request.getRequestId(), txnCoord,
                    TransactionState.LoadJobSourceType.BACKEND_STREAMING, timeoutSecond,
                    request.getTxnInsertSchemaVersions());
        } else {
            txnId = Env.getCurrentGlobalTransactionMgr().beginTransaction(
                    db.getId(), Lists.newArrayList(table.getId()), request.getLabel(), request.getRequestId(),
                    txnCoord, TransactionState.LoadJobSourceType.BACKEND_STREAMING, -1, timeoutSecond);
        }
        TLoadTxnBeginResult result = new TLoadTxnBeginResult();
        result.setTxnId(txnId).setDbId(db.getId());
        return result;
    }

    @Override
    public TBeginTxnResult beginTxn(TBeginTxnRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn begin request: {}, client: {}", request, clientAddr);
        }

        TBeginTxnResult result = new TBeginTxnResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            TBeginTxnResult tmpRes = beginTxnImpl(request, clientAddr);
            result.setTxnId(tmpRes.getTxnId()).setDbId(tmpRes.getDbId());
            if (tmpRes.isSetSubTxnIds()) {
                result.setSubTxnIds(tmpRes.getSubTxnIds());
            }
        } catch (DuplicatedRequestException e) {
            // this is a duplicate request, just return previous txn id
            LOG.warn("duplicate request for stream load. request id: {}, txn: {}", e.getDuplicatedRequestId(),
                    e.getTxnId());
            result.setTxnId(e.getTxnId());
        } catch (LabelAlreadyUsedException e) {
            status.setStatusCode(TStatusCode.LABEL_ALREADY_EXISTS);
            status.addToErrorMsgs(e.getMessage());
            result.setJobStatus(e.getJobStatus());
        } catch (UserException e) {
            LOG.warn("failed to begin: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    private TBeginTxnResult beginTxnImpl(TBeginTxnRequest request, String clientIp) throws UserException {
        /// Check required arg: user, passwd, db, tables, label
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }
        if (!request.isSetTableIds()) {
            throw new UserException("table ids is not set");
        }
        if (!request.isSetLabel()) {
            throw new UserException("label is not set");
        }

        // step 1: check auth
        if (Strings.isNullOrEmpty(request.getToken())) {
            // lookup table ids && convert into tableNameList
            List<String> tableNameList = getTableNames(request.getDb(), request.getTableIds());
            checkPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(), tableNameList,
                    request.getUserIp(), PrivPredicate.LOAD);
        }

        // step 2: check label
        if (Strings.isNullOrEmpty(request.getLabel())) {
            throw new UserException("empty label in begin request");
        }

        // step 3: check database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db = env.getInternalCatalog().getDbNullable(fullDbName);
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new MetaNotFoundException("unknown database, database=" + dbName);
        }

        // step 4: fetch all tableIds
        // table ids is checked at step 1
        List<Long> tableIdList = request.getTableIds();

        // step 5: get timeout
        long timeoutSecond = request.isSetTimeout() ? request.getTimeout() : Config.stream_load_default_timeout_second;

        Backend backend = Env.getCurrentSystemInfo().getBackend(request.getBackendId());
        long startTime = backend != null ? backend.getLastStartTime() : 0;
        TxnCoordinator txnCoord = new TxnCoordinator(TxnSourceType.BE, request.getBackendId(), clientIp, startTime);
        // step 6: begin transaction
        long txnId = Env.getCurrentGlobalTransactionMgr().beginTransaction(
                db.getId(), tableIdList, request.getLabel(), request.getRequestId(), txnCoord,
                TransactionState.LoadJobSourceType.BACKEND_STREAMING, -1, timeoutSecond);

        // step 7: return result
        TBeginTxnResult result = new TBeginTxnResult();
        result.setTxnId(txnId).setDbId(db.getId());
        if (request.isSetSubTxnNum() && request.getSubTxnNum() > 0) {
            result.addToSubTxnIds(txnId);
            for (int i = 0; i < request.getSubTxnNum() - 1; i++) {
                result.addToSubTxnIds(Env.getCurrentGlobalTransactionMgr().getNextTransactionId());
            }
        }
        return result;
    }

    @Override
    public TLoadTxnCommitResult loadTxnPreCommit(TLoadTxnCommitRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn pre-commit request: {}, backend: {}",
                    ThriftLogHelper.requestForLog(request), clientAddr);
        }

        TLoadTxnCommitResult result = new TLoadTxnCommitResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            loadTxnPreCommitImpl(request);
        } catch (UserException e) {
            LOG.warn("failed to pre-commit txn: {}: {}", request.getTxnId(), e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }


    public TGetEncryptionKeysResult getEncryptionKeys(TGetEncryptionKeysRequest request) {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive getDataKeys request: {}, backend: {}", request, clientAddr);
        }

        TGetEncryptionKeysResult result = new TGetEncryptionKeysResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }
        try {
            List<TEncryptionKey> tKeys = new ArrayList<>();
            List<EncryptionKey> keys = Env.getCurrentEnv().getKeyManager().getAllMasterKeys();
            for (EncryptionKey key : keys) {
                tKeys.add(key.toThrift());
            }
            result.setMasterKeys(tKeys);
        } catch (Exception e) {
            LOG.warn("failed to getDataKeys: {}: {}", request, e.getMessage());
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    private List<Table> queryLoadCommitTables(TLoadTxnCommitRequest request, Database db) throws UserException {
        if (request.isSetTableId() && request.getTableId() > 0) {
            Table table = Env.getCurrentEnv().getInternalCatalog().getTableByTableId(request.getTableId());
            if (table == null) {
                throw new MetaNotFoundException("unknown table, table_id=" + request.getTableId());
            }
            return Collections.singletonList(table);
        }

        List<String> tbNames;
        // check has multi table
        if (CollectionUtils.isNotEmpty(request.getTbls())) {
            tbNames = request.getTbls();
        } else {
            tbNames = Collections.singletonList(request.getTbl());
        }
        List<Table> tables = new ArrayList<>(tbNames.size());
        for (String tbl : tbNames) {
            OlapTable table = (OlapTable) db.getTableOrMetaException(tbl, TableType.OLAP);
            tables.add(table);
        }
        if (tables.size() > 1) {
            tables.sort(Comparator.comparing(Table::getId));
        }
        // if it has multi table, use multi table and update multi table running
        // transaction table ids
        if (CollectionUtils.isNotEmpty(request.getTbls())) {
            List<Long> multiTableIds = tables.stream().map(Table::getId).collect(Collectors.toList());
            Env.getCurrentGlobalTransactionMgr()
                    .updateMultiTableRunningTransactionTableIds(db.getId(), request.getTxnId(), multiTableIds);
            if (LOG.isDebugEnabled()) {
                LOG.debug("txn {} has multi table {}", request.getTxnId(), request.getTbls());
            }
        }
        return tables;
    }

    private void loadTxnPreCommitImpl(TLoadTxnCommitRequest request) throws UserException {
        if (request.isSetToken()) {
            if (!checkToken(request.getToken())) {
                throw new AuthenticationException("Invalid token");
            }
        } else {
            if (CollectionUtils.isNotEmpty(request.getTbls())) {
                checkPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(), request.getTbls(),
                        request.getUserIp(), PrivPredicate.LOAD,
                        toForwardedCertificateInfo(request.getCertBasedAuth()));
            } else {
                checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbl(), request.getUserIp(), PrivPredicate.LOAD,
                        toForwardedCertificateInfo(request.getCertBasedAuth()));
            }
        }

        // get database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db;
        if (request.isSetDbId() && request.getDbId() > 0) {
            db = env.getInternalCatalog().getDbNullable(request.getDbId());
        } else {
            db = env.getInternalCatalog().getDbNullable(fullDbName);
        }
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new UserException("unknown database, database=" + dbName);
        }

        long timeoutMs = request.isSetThriftRpcTimeoutMs() ? request.getThriftRpcTimeoutMs() / 2 : 5000;
        List<Table> tables = queryLoadCommitTables(request, db);
        Env.getCurrentGlobalTransactionMgr()
                .preCommitTransaction2PC(db, tables, request.getTxnId(),
                        TabletCommitInfo.fromThrift(request.getCommitInfos()), timeoutMs,
                        TxnCommitAttachment.fromThrift(request.txnCommitAttachment));
    }

    @Override
    public TLoadTxn2PCResult loadTxn2PC(TLoadTxn2PCRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn 2PC request: {}, backend: {}", ThriftLogHelper.requestForLog(request), clientAddr);
        }

        TLoadTxn2PCResult result = new TLoadTxn2PCResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            loadTxn2PCImpl(request);
        } catch (UserException e) {
            LOG.warn("failed to {} txn {}: {}", request.getOperation(), request.getTxnId(), e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    private void loadTxn2PCImpl(TLoadTxn2PCRequest request) throws UserException {
        String dbName = request.getDb();
        if (Strings.isNullOrEmpty(dbName)) {
            throw new UserException("No database selected.");
        }

        String fullDbName = dbName;

        // get database
        Env env = Env.getCurrentEnv();
        Database database = env.getInternalCatalog().getDbNullable(fullDbName);
        if (database == null) {
            throw new UserException("unknown database, database=" + fullDbName);
        }

        String txnOperation = request.getOperation().trim();
        if (!request.isSetTxnId()) {
            List<TransactionStatus> statusList = new ArrayList<>();
            statusList.add(TransactionStatus.PRECOMMITTED);
            if (txnOperation.equalsIgnoreCase("abort")) {
                statusList.add(TransactionStatus.PREPARE);
            }
            request.setTxnId(Env.getCurrentGlobalTransactionMgr()
                    .getTransactionIdByLabel(database.getId(), request.getLabel(), statusList));
        }
        TransactionState transactionState = Env.getCurrentGlobalTransactionMgr()
                .getTransactionState(database.getId(), request.getTxnId());
        if (transactionState == null) {
            throw new UserException("transaction [" + request.getTxnId() + "] not found");
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("txn {} has multi table {}", request.getTxnId(), transactionState.getTableIdList());
        }
        List<Long> tableIdList = transactionState.getTableIdList();
        List<Table> tableList = new ArrayList<>();
        // if table was dropped, stream load must can abort.
        if (txnOperation.equalsIgnoreCase("abort")) {
            tableList = database.getTablesOnIdOrderIfExist(tableIdList);
        } else {
            tableList = database.getTablesOnIdOrderOrThrowException(tableIdList);
        }
        for (Table table : tableList) {
            // check auth
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    table.getName(),
                    request.getUserIp(), PrivPredicate.LOAD,
                    toForwardedCertificateInfo(request.getCertBasedAuth()));
        }

        if (txnOperation.equalsIgnoreCase("commit")) {
            long timeoutMs = request.isSetThriftRpcTimeoutMs() ? request.getThriftRpcTimeoutMs() / 2 : 5000;
            Env.getCurrentGlobalTransactionMgr()
                    .commitTransaction2PC(database, tableList, request.getTxnId(), timeoutMs);
        } else if (txnOperation.equalsIgnoreCase("abort")) {
            Env.getCurrentGlobalTransactionMgr().abortTransaction2PC(database.getId(), request.getTxnId(), tableList);
        } else {
            throw new UserException("transaction operation should be \'commit\' or \'abort\'");
        }
    }

    @Override
    public TLoadTxnCommitResult loadTxnCommit(TLoadTxnCommitRequest request) throws TException {
        multiTableFragmentInstanceIdIndexMap.remove(request.getTxnId());
        deleteMultiTableStreamLoadJobIndex(request.getTxnId());
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn commit request: {}, backend: {}",
                    ThriftLogHelper.requestForLog(request), clientAddr);
        }

        TLoadTxnCommitResult result = new TLoadTxnCommitResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        if (DebugPointUtil.isEnable("load.commit_timeout")) {
            try {
                Thread.sleep(60 * 1000);
            } catch (InterruptedException e) {
                LOG.warn("failed to sleep", e);
            }
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs("load commit timeout");
            return result;
        }

        try {
            if (!loadTxnCommitImpl(request)) {
                // committed success but not visible
                status.setStatusCode(TStatusCode.PUBLISH_TIMEOUT);
                status.addToErrorMsgs("transaction commit successfully, BUT data will be visible later");
            }
        } catch (UserException e) {
            LOG.warn("failed to commit txn: {}", request.getTxnId(), e);
            // DELETE_BITMAP_LOCK_ERR will be retried on be
            if (e.getErrorCode() == InternalErrorCode.DELETE_BITMAP_LOCK_ERR) {
                status.setStatusCode(TStatusCode.DELETE_BITMAP_LOCK_ERROR);
                status.addToErrorMsgs(e.getMessage());
            } else {
                status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
                status.addToErrorMsgs(e.getMessage());
            }
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    // return true if commit success and publish success, return false if publish
    // timeout
    private boolean loadTxnCommitImpl(TLoadTxnCommitRequest request) throws UserException {
        if (request.isSetToken()) {
            checkTokenOrThrow(request.getToken());
        } else {
            if (CollectionUtils.isNotEmpty(request.getTbls())) {
                checkPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbls(), request.getUserIp(), PrivPredicate.LOAD,
                        toForwardedCertificateInfo(request.getCertBasedAuth()));
            } else {
                checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbl(), request.getUserIp(), PrivPredicate.LOAD,
                        toForwardedCertificateInfo(request.getCertBasedAuth()));
            }
        }
        if (request.groupCommit) {
            try {
                Env.getCurrentEnv().getGroupCommitManager().updateLoadData(request.table_id, request.receiveBytes);
            } catch (Exception e) {
                LOG.warn("Failed to update group commit load data, {}", e.getMessage());
            }
        }

        // get database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db;
        if (request.isSetDbId() && request.getDbId() > 0) {
            db = env.getInternalCatalog().getDbNullable(request.getDbId());
        } else {
            db = env.getInternalCatalog().getDbNullable(fullDbName);
        }
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new UserException("unknown database, database=" + dbName + " request.isSetDbId(): "
                    + request.isSetDbId() + " id: " + Long.toString(request.isSetDbId() ? request.getDbId() : 0)
                    + " fullDbName: " + fullDbName);
        }
        long timeoutMs = request.isSetThriftRpcTimeoutMs() ? request.getThriftRpcTimeoutMs() / 2
                : Config.try_commit_lock_timeout_seconds * 1000;
        List<Table> tables = queryLoadCommitTables(request, db);
        return Env.getCurrentGlobalTransactionMgr()
                .commitAndPublishTransaction(db, tables, request.getTxnId(),
                        TabletCommitInfo.fromThrift(request.getCommitInfos()), timeoutMs,
                        TxnCommitAttachment.fromThrift(request.txnCommitAttachment));
    }

    @Override
    public TCommitTxnResult commitTxn(TCommitTxnRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn commit request: {}, client: {}", request, clientAddr);
        }

        TCommitTxnResult result = new TCommitTxnResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            if (!commitTxnImpl(request)) {
                // committed success but not visible
                status.setStatusCode(TStatusCode.PUBLISH_TIMEOUT);
                status.addToErrorMsgs("transaction commit successfully, BUT data will be visible later");
            }
        } catch (UserException e) {
            LOG.warn("failed to commit txn: {}: {}", request.getTxnId(), e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }
        return result;
    }

    // return true if commit success and publish success, return false if publish
    // timeout
    private boolean commitTxnImpl(TCommitTxnRequest request) throws UserException {
        /// Check required arg: user, passwd, db, txn_id, commit_infos
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }
        if (!request.isSetTxnId()) {
            throw new UserException("txn_id is not set");
        }
        if (request.isSetTxnInsert() && request.isTxnInsert()) {
            if (!request.isSetSubTxnInfos()) {
                throw new UserException("sub_txn_infos is not set");
            }
        } else {
            if (!request.isSetCommitInfos()) {
                throw new UserException("commit_infos is not set");
            }
        }

        // Step 1: get && check database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db;
        if (request.isSetDbId() && request.getDbId() > 0) {
            db = env.getInternalCatalog().getDbNullable(request.getDbId());
        } else {
            db = env.getInternalCatalog().getDbNullable(fullDbName);
        }
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new UserException("unknown database, database=" + dbName);
        }

        // Step 2: get tables
        TransactionState transactionState = Env.getCurrentGlobalTransactionMgr()
                .getTransactionState(db.getId(), request.getTxnId());

        if (transactionState == null) {
            throw new UserException("transaction [" + request.getTxnId() + "] not found");
        }
        List<Long> tableIdList = transactionState.getTableIdList();
        // if table was dropped, transaction must be aborted
        List<Table> tableList = db.getTablesOnIdOrderOrThrowException(tableIdList);

        // Step 3: check auth
        if (request.isSetToken()) {
            checkTokenOrThrow(request.getToken());
        } else {
            List<String> tables = tableList.stream().map(Table::getName).collect(Collectors.toList());
            checkPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(), tables,
                    request.getUserIp(), PrivPredicate.LOAD);
        }

        // Step 4: get timeout
        long timeoutMs = request.isSetThriftRpcTimeoutMs() ? request.getThriftRpcTimeoutMs() / 2
                : Config.try_commit_lock_timeout_seconds * 1000;

        // Step 5: commit and publish
        if (request.isSetTxnInsert() && request.isTxnInsert()) {
            List<Long> subTxnIds = new ArrayList<>();
            List<SubTransactionState> subTransactionStates = new ArrayList<>();
            for (TSubTxnInfo subTxnInfo : request.getSubTxnInfos()) {
                TableIf table = db.getTableNullable(subTxnInfo.getTableId());
                if (table == null) {
                    continue;
                }
                subTxnIds.add(subTxnInfo.getSubTxnId());
                subTransactionStates.add(
                        new SubTransactionState(subTxnInfo.getSubTxnId(), (Table) table,
                                subTxnInfo.getTabletCommitInfos(), null));
            }
            transactionState.setSubTxnIds(subTxnIds);
            return Env.getCurrentGlobalTransactionMgr()
                    .commitAndPublishTransaction(db, request.getTxnId(),
                            subTransactionStates, timeoutMs);
        } else if (!request.isOnlyCommit()) {
            return Env.getCurrentGlobalTransactionMgr()
                    .commitAndPublishTransaction(db, tableList,
                            request.getTxnId(),
                            TabletCommitInfo.fromThrift(request.getCommitInfos()), timeoutMs,
                            TxnCommitAttachment.fromThrift(request.getTxnCommitAttachment()));
        } else {
            // single table commit, so don't need to wait for publish.
            Env.getCurrentGlobalTransactionMgr()
                    .commitTransaction(db, tableList,
                            request.getTxnId(),
                            TabletCommitInfo.fromThrift(request.getCommitInfos()), timeoutMs,
                            TxnCommitAttachment.fromThrift(request.getTxnCommitAttachment()));
            return true;
        }
    }

    @Override
    public TLoadTxnRollbackResult loadTxnRollback(TLoadTxnRollbackRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn rollback request: {}, backend: {}",
                    ThriftLogHelper.requestForLog(request), clientAddr);
        }
        TLoadTxnRollbackResult result = new TLoadTxnRollbackResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }
        try {
            if (DebugPointUtil.isEnable("FrontendServiceImpl.loadTxnRollback.error")) {
                throw new UserException("FrontendServiceImpl.loadTxnRollback.error");
            }
            loadTxnRollbackImpl(request);
        } catch (MetaNotFoundException e) {
            LOG.warn("failed to rollback txn, id: {}, label: {}", request.getTxnId(), request.getLabel(), e);
            status.setStatusCode(TStatusCode.NOT_FOUND);
            status.addToErrorMsgs(e.getMessage());
        } catch (UserException e) {
            LOG.warn("failed to rollback txn, id: {}, label: {}", request.getTxnId(), request.getLabel(), e);
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    private void loadTxnRollbackImpl(TLoadTxnRollbackRequest request) throws UserException {
        if (request.isSetToken()) {
            checkTokenOrThrow(request.getToken());
        } else {
            // multi table load
            if (CollectionUtils.isNotEmpty(request.getTbls())) {
                for (String tbl : request.getTbls()) {
                    checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                            tbl,
                            request.getUserIp(), PrivPredicate.LOAD);
                }
            } else {
                checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbl(),
                        request.getUserIp(), PrivPredicate.LOAD);
            }
        }
        String dbName = request.getDb();
        Database db;
        if (request.isSetDbId() && request.getDbId() > 0) {
            db = Env.getCurrentInternalCatalog().getDbNullable(request.getDbId());
        } else {
            db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        }
        if (db == null) {
            throw new MetaNotFoundException("db " + request.getDb() + " does not exist");
        }
        long dbId = db.getId();
        if (request.getTxnId() > 0) { // txnId is required in thrift
            TransactionState transactionState = Env.getCurrentGlobalTransactionMgr()
                    .getTransactionState(dbId, request.getTxnId());
            if (transactionState == null) {
                throw new UserException("transaction [" + request.getTxnId() + "] not found");
            }
            List<Table> tableList = db.getTablesOnIdOrderIfExist(transactionState.getTableIdList());
            Env.getCurrentGlobalTransactionMgr().abortTransaction(dbId, request.getTxnId(),
                    request.isSetReason() ? request.getReason() : "system cancel",
                    TxnCommitAttachment.fromThrift(request.getTxnCommitAttachment()), tableList);
        } else if (request.isSetLabel()) {
            Env.getCurrentGlobalTransactionMgr()
                    .abortTransaction(db.getId(), request.getLabel(),
                            request.isSetReason() ? request.getReason() : "system cancel");
        } else {
            throw new UserException("must set txn_id or label");
        }
    }

    @Override
    public TRollbackTxnResult rollbackTxn(TRollbackTxnRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive txn rollback request: {}, client: {}", request, clientAddr);
        }
        TRollbackTxnResult result = new TRollbackTxnResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            rollbackTxnImpl(request);
        } catch (UserException e) {
            LOG.warn("failed to rollback txn {}: {}", request.getTxnId(), e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    private void rollbackTxnImpl(TRollbackTxnRequest request) throws UserException {
        /// Check required arg: user, passwd, db, txn_id
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }
        if (!request.isSetTxnId()) {
            throw new UserException("txn_id is not set");
        }

        // Step 1: get && check database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db;
        if (request.isSetDbId() && request.getDbId() > 0) {
            db = env.getInternalCatalog().getDbNullable(request.getDbId());
        } else {
            db = env.getInternalCatalog().getDbNullable(fullDbName);
        }
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new UserException("unknown database, database=" + dbName);
        }

        // Step 2: get tables
        TransactionState transactionState = Env.getCurrentGlobalTransactionMgr()
                .getTransactionState(db.getId(), request.getTxnId());
        if (transactionState == null) {
            throw new UserException("transaction [" + request.getTxnId() + "] not found");
        }
        List<Long> tableIdList = transactionState.getTableIdList();
        List<Table> tableList = db.getTablesOnIdOrderOrThrowException(tableIdList);

        // Step 3: check auth
        if (request.isSetToken()) {
            checkTokenOrThrow(request.getToken());
        } else {
            List<String> tables = tableList.stream().map(Table::getName).collect(Collectors.toList());
            checkPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(), tables,
                    request.getUserIp(), PrivPredicate.LOAD);
        }

        // Step 4: abort txn
        Env.getCurrentGlobalTransactionMgr().abortTransaction(db.getId(), request.getTxnId(),
                request.isSetReason() ? request.getReason() : "system cancel",
                TxnCommitAttachment.fromThrift(request.getTxnCommitAttachment()), tableList);
    }

    private void checkTokenOrThrow(String token) throws AuthenticationException {
        if (!checkToken(token)) {
            throw new AuthenticationException("Invalid token");
        }
    }

    @Override
    public TBeginRemoteTxnResult beginRemoteTxn(TBeginRemoteTxnRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive remote txn begin request: {}, client: {}", request, clientAddr);
        }

        TBeginRemoteTxnResult result = new TBeginRemoteTxnResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbl(), clientAddr, PrivPredicate.LOAD);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            long txnId = beginRemoteTxnImpl(request);
            result.setTxnId(txnId);
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (AnalysisException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (LabelAlreadyUsedException e) {
            status.setStatusCode(TStatusCode.LABEL_ALREADY_EXISTS);
            status.addToErrorMsgs(e.getMessage());
        } catch (BeginTransactionException e) {
            // txn running/publishing num exceed limit
            status.setStatusCode(TStatusCode.TOO_MANY_TASKS);
            status.addToErrorMsgs(e.getMessage());
        } catch (DuplicatedRequestException e) {
            status.setStatusCode(TStatusCode.ALREADY_EXIST);
            status.addToErrorMsgs(e.getMessage());
        } catch (QuotaExceedException e) {
            status.setStatusCode(TStatusCode.LIMIT_REACH);
            status.addToErrorMsgs(e.getMessage());
        } catch (MetaNotFoundException e) {
            status.setStatusCode(TStatusCode.NOT_FOUND);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when begin remote txn", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private OlapTable getRemoteWriteTarget(Database db, String name) throws UserException {
        if (StringUtils.isEmpty(name)) {
            throw new AnalysisException("table name is empty");
        }
        OlapTable target = (OlapTable) db.getTableOrMetaException(name, TableType.OLAP);
        if (target.hasChangelog()) {
            throw new AnalysisException(RemoteOlapTable.CHANGELOG_WRITE_ERROR);
        }
        return target;
    }

    private long beginRemoteTxnImpl(TBeginRemoteTxnRequest request)
            throws UserException {

        String fullDbName = request.getDb();
        Database db = Env.getCurrentInternalCatalog().getDbNullable(fullDbName);
        if (db == null) {
            throw new MetaNotFoundException("unknown database, database=" + fullDbName);
        }
        OlapTable table = getRemoteWriteTarget(db, request.getTbl());

        long timeoutMs = request.getTimeoutMs();
        long timeoutSecond = timeoutMs > 0 ? TimeUnit.MILLISECONDS.toSeconds(timeoutMs)
                : Config.stream_load_default_timeout_second;

        TxnCoordinator coordinator = new TxnCoordinator(TxnSourceType.FE, 0L,
                FrontendOptions.getLocalHostAddress(), ExecuteEnv.getInstance().getStartupTime());
        return Env.getCurrentGlobalTransactionMgr().beginTransaction(
                db.getId(), ImmutableList.of(table.getId()), request.getLabel(),
                null, coordinator, TransactionState.LoadJobSourceType.BACKEND_STREAMING, -1, timeoutSecond);
    }

    @Override
    public TCommitRemoteTxnResult commitRemoteTxn(TCommitRemoteTxnRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive remote txn commit request: {}, client: {}", request, clientAddr);
        }

        TCommitRemoteTxnResult result = new TCommitRemoteTxnResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                checkDbPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(), clientAddr,
                        PrivPredicate.LOAD);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            result.setTxnStatus(commitRemoteTxnImpl(request));
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (UserException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(e.getMessage());
        }
        return result;
    }

    private boolean commitRemoteTxnImpl(TCommitRemoteTxnRequest request) throws UserException {
        String dbName = request.getDb();
        Database db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new MetaNotFoundException("unknown database, database=" + dbName);
        }
        OlapTable table = getRemoteWriteTarget(db, request.getTbl());
        // The destination checks every local index. A sender's cached metadata can predate a completed rollup.
        return Env.getCurrentGlobalTransactionMgr().commitAndPublishTransaction(
                db, Lists.newArrayList(table),
                request.getTxnId(),
                TabletCommitInfo.fromThrift(request.getCommitInfos()),
                request.getInsertVisibleTimeoutMs(), null);
    }

    @Override
    public TAbortRemoteTxnResult abortRemoteTxn(TAbortRemoteTxnRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive remote txn abort request: {}, client: {}", request, clientAddr);
        }

        TAbortRemoteTxnResult result = new TAbortRemoteTxnResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                checkDbPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        clientAddr, PrivPredicate.LOAD);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            abortRemoteTxnImpl(request);
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (UserException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when abort remote txn {}", request.getTxnId(), e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private void abortRemoteTxnImpl(TAbortRemoteTxnRequest request) throws UserException {
        long txnId = request.getTxnId();
        String dbName = request.getDb();
        Database db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new MetaNotFoundException("unknown database, database=" + dbName);
        }
        String reason = request.isSetReason() ? request.getReason() : "remote abort";
        Env.getCurrentGlobalTransactionMgr().abortTransaction(db.getId(), txnId, reason);
    }

    @Override
    public TMasterAddressResult getMasterAddress(TMasterAddressRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get master address request: {}, client: {}", request, clientAddr);
        }
        TMasterAddressResult result = new TMasterAddressResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                final String fullUserName = request.getUser();
                List<UserIdentity> currentUser = Lists.newArrayList();
                Env.getCurrentEnv().getAuth()
                        .checkPlainPassword(fullUserName, clientAddr, request.getPasswd(), currentUser);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when check master address", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }

        return result;
    }

    @Override
    public TAddOrDropPartitionsResult addOrDropPartitions(TAddOrDropPartitionsRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get master address request: {}, client: {}", request, clientAddr);
        }
        TAddOrDropPartitionsResult result = new TAddOrDropPartitionsResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbl(), clientAddr, PrivPredicate.ALTER);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            addOrDropPartitionsImpl(request);
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (DdlException e) {
            status.setStatusCode(TStatusCode.ABORTED);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when modify partitions", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }

        return result;
    }

    private void addOrDropPartitionsImpl(TAddOrDropPartitionsRequest request) throws DdlException {
        String dbName = request.getDb();
        Database db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Database not found: " + dbName);
        }
        if (StringUtils.isEmpty(request.getTbl())) {
            throw new DdlException("Table name is empty");
        }
        OlapTable olapTable = (OlapTable) db.getTableNullable(request.getTbl());
        if (olapTable == null) {
            throw new DdlException("Table not found: " + request.getTbl());
        }
        try {
            if (!olapTable.writeLockIfExist()) {
                throw new DdlException("Table write lock failed: " + request.getTbl());
            }
            if (request.is_drop) {
                for (String partitionName : request.getPartitionNames()) {
                    if ((olapTable).getPartition(partitionName, request.is_temp) == null) {
                        continue;
                    }
                    Env.getCurrentEnv().dropPartition(
                            (Database) olapTable.getDatabase(), olapTable,
                            new DropPartitionOp(true, partitionName, request.is_temp, request.is_force));
                    LOG.info("successfully drop {}partition [{}] for [{}]", request.is_temp ? "temp " : "",
                            partitionName, olapTable.getName());
                }
            } else {
                List<String> partitionNames = request.getPartitionNames();
                List<String> tempPartitionNames = request.getTempPartitionNames();
                for (int i = 0; i < partitionNames.size(); i++) {
                    Env.getCurrentEnv().addPartitionLike(db, request.getTbl(),
                            new AddPartitionLikeOp(tempPartitionNames.get(i), partitionNames.get(i), request.is_temp));
                    LOG.info("successfully add {}partition [{}] for [{}]", request.is_temp ? "temp " : "",
                            partitionNames.get(i), olapTable.getName());
                }
            }
        } catch (DdlException e) {
            LOG.info("{} partition failed for [{}]", request.is_drop ? "drop" : "add", request.getTbl(), e);
            throw e;
        } finally {
            olapTable.writeUnlock();
        }
    }

    @Override
    public TReplacePartitionsResult replacePartitions(TReplacePartitionsRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get master address request: {}, client: {}", request, clientAddr);
        }
        TReplacePartitionsResult result = new TReplacePartitionsResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbl(), clientAddr, PrivPredicate.ALTER);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            replacePartitionsImpl(request);
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (DdlException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when replace partitions", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private void replacePartitionsImpl(TReplacePartitionsRequest request) throws DdlException {
        String dbName = request.getDb();
        Database db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Database not found: " + dbName);
        }
        if (StringUtils.isEmpty(request.getTbl())) {
            throw new DdlException("Table name is empty");
        }
        OlapTable olapTable = (OlapTable) db.getTableNullable(request.getTbl());
        if (olapTable == null) {
            throw new DdlException("Table not found: " + request.getTbl());
        }
        try {
            if (!olapTable.writeLockIfExist()) {
                throw new DdlException("Table write lock failed: " + request.getTbl());
            }
            Map<String, String> properties = Maps.newHashMap();
            properties.put(PropertyAnalyzer.PROPERTIES_USE_TEMP_PARTITION_NAME, "false");
            ReplacePartitionOp replacePartitionOp = new ReplacePartitionOp(
                    new PartitionNamesInfo(false, request.getPartitionNames()),
                    new PartitionNamesInfo(true, request.getTempPartitionNames()), request.is_force, properties);
            if (replacePartitionOp.getTempPartitionNames().isEmpty()) {
                return;
            }
            Env.getCurrentEnv()
                    .replaceTempPartition((Database) olapTable.getDatabase(),
                            olapTable, replacePartitionOp);
        } catch (DdlException e) {
            LOG.warn("replace partition failed for [{}], err={}",
                    request.getTbl(), Util.getRootCauseMessage(e), e);
            throw e;
        } finally {
            olapTable.writeUnlock();
        }
    }

    @Override
    public TInsertOverwriteRegisterResult registerInsertOverwriteTask(TInsertOverwriteRegisterRequest request)
            throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get master address request: {}, client: {}", request, clientAddr);
        }
        TInsertOverwriteRegisterResult result = new TInsertOverwriteRegisterResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                final String fullUserName = request.getUser();
                List<UserIdentity> currentUser = Lists.newArrayList();
                Env.getCurrentEnv().getAuth()
                        .checkPlainPassword(fullUserName, clientAddr, request.getPasswd(), currentUser);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            if (request.isSetPartitionNames()) {
                result.setTaskId((registerTaskImpl(request.getDb(), request.getTbl(), request.getPartitionNames())));
            } else if (request.isSetGroupId()) {
                registerTaskInGroupImpl(request.getGroupId(), request.getTaskId());
            } else {
                result.setGroupId(registerTaskGroupImpl(request.getDb(), request.getTbl()));
            }
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (DdlException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when register insert overwrite task", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private long registerTaskImpl(String dbName, String tblName, List<String> tempPartitionNames) throws Exception {
        DatabaseIf db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Database not found: " + dbName);
        }
        if (StringUtils.isEmpty(tblName)) {
            throw new DdlException("Table name is empty");
        }
        TableIf tbl = db.getTableNullable(tblName);
        if (tbl == null) {
            throw new DdlException("Table not found: " + tblName);
        }
        return Env.getCurrentEnv().getInsertOverwriteManager().registerTask(tbl, tempPartitionNames);
    }

    public long registerTaskGroupImpl(String dbName, String tableName) throws Exception {
        DatabaseIf db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Database not found: " + dbName);
        }
        if (StringUtils.isEmpty(tableName)) {
            throw new DdlException("Table name is empty");
        }
        TableIf tbl = db.getTableNullable(tableName);
        if (tbl == null) {
            throw new DdlException("Table not found: " + tableName);
        }
        return Env.getCurrentEnv().getInsertOverwriteManager().registerTaskGroup(tbl);
    }

    public void registerTaskInGroupImpl(long groupId, long taskId) throws Exception {
        Env.getCurrentEnv().getInsertOverwriteManager().registerTaskInGroup(groupId, taskId);
    }

    @Override
    public TInsertOverwriteTaskResult insertOverwriteTaskAction(TInsertOverwriteTaskRequest request)
            throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get master address request: {}, client: {}", request, clientAddr);
        }
        TInsertOverwriteTaskResult result = new TInsertOverwriteTaskResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                final String fullUserName = request.getUser();
                List<UserIdentity> currentUser = Lists.newArrayList();
                Env.getCurrentEnv().getAuth()
                        .checkPlainPassword(fullUserName, clientAddr, request.getPasswd(), currentUser);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            if (request.is_success) {
                if (request.isSetGroupId()) {
                    taskGroupSuccessImpl(request.getDb(), request.getTbl(),
                            request.getGroupId(), request.isForceDropPartition());
                } else if (request.isSetTaskId()) {
                    taskSuccessImpl(request.getTaskId());
                }
            } else {
                if (request.isSetGroupId()) {
                    taskGroupFailImpl(request.getGroupId());
                } else if (request.isSetTaskId()) {
                    taskFailImpl(request.getTaskId());
                }
            }
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (DdlException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when insert overwrite task action", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private void taskGroupSuccessImpl(String dbName, String tblName,
            long groupId, boolean forceDropPartition) throws Exception {
        DatabaseIf db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Database not found: " + dbName);
        }
        if (StringUtils.isEmpty(tblName)) {
            throw new DdlException("Table name is empty");
        }
        TableIf tbl = db.getTableNullable(tblName);
        if (tbl == null) {
            throw new DdlException("Table not found: " + tblName);
        }
        Env.getCurrentEnv().getInsertOverwriteManager().taskGroupSuccess(groupId, (OlapTable) tbl, forceDropPartition);
    }

    private void taskSuccessImpl(long taskId) throws Exception {
        Env.getCurrentEnv().getInsertOverwriteManager().taskSuccess(taskId);
    }

    private void taskGroupFailImpl(long groupId) throws Exception {
        Env.getCurrentEnv().getInsertOverwriteManager().taskGroupFail(groupId);
    }

    private void taskFailImpl(long taskId) throws Exception {
        Env.getCurrentEnv().getInsertOverwriteManager().taskFail(taskId);
    }

    @Override
    public TInsertOverwriteRecordResult addOrDropInsertOverwriteRecord(TInsertOverwriteRecordRequest request)
            throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive add or drop insert overwrite record request: {}, client: {}", request, clientAddr);
        }
        TInsertOverwriteRecordResult result = new TInsertOverwriteRecordResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                        request.getTbl(), clientAddr, PrivPredicate.LOAD);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            if (request.is_add) {
                recordRunningTableOrExceptionImpl(request.getDb(), request.getTbl());
            } else {
                dropRunningRecordImpl(request.getDb(), request.getTbl());
            }
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (DdlException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        }  catch (Throwable e) {
            LOG.warn("unknown exception when add or drop insert overwrite record", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private void recordRunningTableOrExceptionImpl(String dbName, String tblName) throws Exception {
        DatabaseIf db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Database not found: " + dbName);
        }
        if (StringUtils.isEmpty(tblName)) {
            throw new DdlException("Table name is empty");
        }
        TableIf tbl = db.getTableNullable(tblName);
        if (tbl == null) {
            throw new DdlException("Table not found: " + tblName);
        }
        Env.getCurrentEnv().getInsertOverwriteManager().recordRunningTableOrException(db, tbl);
    }

    private void dropRunningRecordImpl(String dbName, String tblName) throws Exception {
        DatabaseIf db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
        if (db == null) {
            throw new DdlException("Database not found: " + dbName);
        }
        if (StringUtils.isEmpty(tblName)) {
            throw new DdlException("Table name is empty");
        }
        TableIf tbl = db.getTableNullable(tblName);
        if (tbl == null) {
            throw new DdlException("Table not found: " + tblName);
        }
        Env.getCurrentEnv().getInsertOverwriteManager().dropRunningRecord(db, tbl);
    }

    @Override
    public TRecordFinishedLoadJobResult recordFinishedLoadJobRequest(TRecordFinishedLoadJobRequest request)
            throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive add or drop insert overwrite record request: {}, client: {}", request, clientAddr);
        }
        TRecordFinishedLoadJobResult result = new TRecordFinishedLoadJobResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        try {
            UserIdentity userIdentity = null;
            if (!Strings.isNullOrEmpty(request.getToken())) {
                if (!checkToken(request.getToken())) {
                    throw new AuthenticationException("Invalid token: " + request.getToken());
                }
            } else {
                userIdentity = checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(),
                        request.getDb(), request.getTbl(), clientAddr, PrivPredicate.LOAD);
            }
            result.setMasterAddress(new TNetworkAddress(Env.getCurrentEnv().getMasterHost(),
                    Env.getCurrentEnv().getMasterRpcPort()));
            if (status.getStatusCode() != TStatusCode.OK) {
                return result;
            }
            recordFinishedLoadJobRequestImpl(request.getLabel(), request.getTxnId(), request.getDb(), request.getTbl(),
                    request.getCreateTs(), request.getFailMsg(), request.getTrackingUrl(), request.getFirstErrMsg(),
                    userIdentity, request.getJobId());
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (DdlException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown exception when record finished load job", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private void recordFinishedLoadJobRequestImpl(String label, long txnId, String db, String tbl,
                                                  long createTime, String failMsg, String trackingUrl,
                                                  String firstErrorMsg, UserIdentity userIdentity,
                                                  long jobId) throws Exception {
        DatabaseIf database = Env.getCurrentInternalCatalog().getDbNullable(db);
        if (database == null) {
            throw new DdlException("Database not found: " + db);
        }
        TableIf table = database.getTableNullable(tbl);
        if (table == null) {
            throw new DdlException("Table not found: " + tbl);
        }
        Env.getCurrentEnv().getLoadManager().recordFinishedLoadJob(label, txnId, database.getFullName(), table.getId(),
                EtlJobType.INSERT, createTime, failMsg, trackingUrl, firstErrorMsg, userIdentity, -1);
    }

    private void validateGroupCommitStreamLoad(TStreamLoadPutRequest request) throws UserException {
        // Explicit Group Commit skips loadTxnBegin. The separate load_sql planner handles its own authorization.
        if (!Strings.isNullOrEmpty(request.getLoadSql()) || !request.isSetGroupCommitMode()
                || request.getGroupCommitMode().equalsIgnoreCase("off_mode")) {
            return;
        }

        boolean hasToken = !Strings.isNullOrEmpty(request.getToken());
        if (hasToken) {
            checkTokenOrThrow(request.getToken());
        }

        TMasterOpResult validation = null;
        Env env = Env.getCurrentEnv();
        if (!env.isMaster()) {
            ConnectContext ctx = new ConnectContext();
            ctx.setEnv(env);
            ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(request.getUser(), "%"));
            int timeoutMs = request.isSetThriftRpcTimeoutMs() ? Ints.saturatedCast(request.getThriftRpcTimeoutMs())
                    : 5000;
            validation = new MasterOpExecutor(ctx)
                    .syncJournalAndGetGroupCommitTableStatus(request.getDb(), request.getTbl(), timeoutMs);
        }

        // On a follower, check LOAD privileges after replaying the master's journal.
        if (!hasToken) {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTbl(), request.getUserIp(), PrivPredicate.LOAD,
                    toForwardedCertificateInfo(request.getCertBasedAuth()));
        }
        if (validation != null) {
            // An unauthorized caller must not see the master's table lookup or schema-change error.
            if (validation.getStatusCode() == TStatusCode.NOT_FOUND.getValue()) {
                throw new MetaNotFoundException(validation.getErrMessage());
            }
            MasterOpExecutor.checkGroupCommitResult(validation, "Master failed to validate Group Commit planning");
        }
    }

    @Override
    public TStreamLoadPutResult streamLoadPut(TStreamLoadPutRequest request) {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive stream load put request: {}, backend: {}",
                    ThriftLogHelper.requestForLog(request), clientAddr);
        }

        TStreamLoadPutResult result = new TStreamLoadPutResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);

        StreamLoadHandler streamLoadHandler = new StreamLoadHandler(request, null, result);

        try {
            validateGroupCommitStreamLoad(request);
            streamLoadHandler.setCloudCluster();

            List<TPipelineWorkloadGroup> tWorkloadGroupList = null;
            // mysql load request not carry user info, need fix it later.
            boolean hasUserName = !StringUtils.isEmpty(request.getUser());
            if (Config.enable_workload_group && hasUserName) {
                tWorkloadGroupList = Env.getCurrentEnv().getWorkloadGroupMgr().getWorkloadGroup(ConnectContext.get())
                        .stream()
                        .map(e -> e.toThrift())
                        .collect(Collectors.toList());
            }
            if (!Strings.isNullOrEmpty(request.getLoadSql())) {
                httpStreamPutImpl(request, result);
                if (tWorkloadGroupList != null && tWorkloadGroupList.size() > 0) {
                    result.pipeline_params.setWorkloadGroups(tWorkloadGroupList);
                }
                return result;
            } else {
                streamLoadHandler.generatePlan();
                result.setPipelineParams((TPipelineFragmentParams) streamLoadHandler.getFragmentParams().get(0));
            }
            if (tWorkloadGroupList != null && tWorkloadGroupList.size() > 0) {
                result.pipeline_params.setWorkloadGroups(tWorkloadGroupList);
            }
        } catch (MetaNotFoundException e) {
            status.setStatusCode(TStatusCode.NOT_FOUND);
            status.addToErrorMsgs(e.getMessage());
        } catch (UserException e) {
            logStreamLoadPlanFailure("failed to get stream load plan, label: {}", request, e);
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            logStreamLoadPlanFailure("stream load catch unknown result, label: {}", request, e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(e.getClass().getSimpleName() + ": " + Strings.nullToEmpty(e.getMessage()));
            return result;
        } finally {
            ConnectContext.remove();
        }
        return result;
    }

    private static void logStreamLoadPlanFailure(String message, TStreamLoadPutRequest request, Throwable error) {
        if (Strings.isNullOrEmpty(request.getLoadSql())) {
            LOG.warn(message, request.getLabel(), error);
        } else {
            // SQL planning exceptions can repeat the original input in their message and cause.
            LOG.warn(message + " ({})", request.getLabel(), error.getClass().getSimpleName());
        }
    }

    private void deleteMultiTableStreamLoadJobIndex(long txnId) {
        try {
            Env.getCurrentEnv().getRoutineLoadManager().removeMultiLoadTaskTxnIdToRoutineLoadJobId(txnId);
        } catch (Exception e) {
            LOG.warn("failed to delete multi table stream load job index: {}", e.getMessage());
        }
    }

    @Override
    public TStreamLoadMultiTablePutResult streamLoadMultiTablePut(TStreamLoadPutRequest request) {
        TStreamLoadMultiTablePutResult result = new TStreamLoadMultiTablePutResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);

        List planFragmentParamsList = new ArrayList<>();
        multiTableFragmentInstanceIdIndexMap.putIfAbsent(request.getTxnId(), new AtomicInteger(1));
        AtomicInteger index = multiTableFragmentInstanceIdIndexMap.get(request.getTxnId());
        StreamLoadHandler streamLoadHandler = new StreamLoadHandler(request, index, null);
        try {
            streamLoadHandler.generatePlan();
            planFragmentParamsList.addAll(streamLoadHandler.getFragmentParams());
            if (LOG.isDebugEnabled()) {
                LOG.debug("receive stream load multi table put request result: {}", result);
            }
        }  catch (UserException exception) {
            LOG.warn("failed to get stream load plan: {}", exception.getMessage());
            status = new TStatus(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(exception.getMessage());
            result.setStatus(status);
            try {
                RoutineLoadJob routineLoadJob = Env.getCurrentEnv().getRoutineLoadManager()
                        .getRoutineLoadJobByMultiLoadTaskTxnId(request.getTxnId());
                routineLoadJob.updateState(JobState.PAUSED, new ErrorReason(InternalErrorCode.INTERNAL_ERR,
                            "failed to get stream load plan, " + exception.getMessage()), false);
            } catch (Throwable e) {
                LOG.warn("catch update routine load job error.", e);
            }
            return result;
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(e.getClass().getSimpleName() + ": " + Strings.nullToEmpty(e.getMessage()));
            return result;
        } finally {
            ConnectContext.remove();
        }
        result.setPipelineParams(planFragmentParamsList);
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive stream load multi table put request result: {}", result);
        }
        return result;
    }

    private HttpStreamParams initHttpStreamPlan(TStreamLoadPutRequest request, ConnectContext ctx)
            throws UserException {
        String originStmt = request.getLoadSql();
        HttpStreamParams httpStreamParams;
        try {
            while (DebugPointUtil.isEnable("FE.FrontendServiceImpl.initHttpStreamPlan.block")) {
                Thread.sleep(1000);
                LOG.info("block initHttpStreamPlan");
            }
            StmtExecutor executor = new StmtExecutor(ctx, originStmt);
            httpStreamParams = executor.generateHttpStreamPlan(ctx.queryId());

            Coordinator coord = EnvFactory.getInstance().createCoordinator(ctx, executor.planner(), null);
            coord.setLoadMemLimit(request.getExecMemLimit());
            coord.setQueryType(TQueryType.LOAD);
            TableIf table = httpStreamParams.getTable();
            if (table instanceof OlapTable) {
                boolean isEnableMemtableOnSinkNode = ((OlapTable) table).getTableProperty().getUseSchemaLightChange()
                        ? coord.getQueryOptions().isEnableMemtableOnSinkNode()
                        : false;
                coord.getQueryOptions().setEnableMemtableOnSinkNode(isEnableMemtableOnSinkNode);
            }
            // coord.getQueryOptions().setNewVersionUnixTimestamp(true);
            httpStreamParams.setParams(coord.getStreamLoadPlan());
        } catch (UserException e) {
            LOG.warn("exec sql error ({})", e.getClass().getSimpleName());
            throw e;
        } catch (Throwable e) {
            LOG.warn("exec sql error catch unknown result ({})", e.getClass().getSimpleName());
            throw new UserException("exec sql error catch unknown result. " + e.getMessage());
        }
        return httpStreamParams;
    }

    private void setHttpStreamLoadTableProperties(HttpStreamParams httpStreamParams,
            TStreamLoadPutResult result) {
        OlapTable table = (OlapTable) httpStreamParams.getTable();
        TOlapTableSink sink = httpStreamParams.getParams().getFragment().getOutputSink().getOlapTableSink();
        result.getPipelineParams().setIsMowTable(table.getEnableUniqueKeyMergeOnWrite());
        result.getPipelineParams().setEnableTso(table.enableTso());
        result.setTableId(sink.getTableId());
        result.setBaseSchemaVersion(sink.getBaseSchemaVersion());
        result.setGroupCommitIntervalMs(table.getGroupCommitIntervalMs());
        result.setGroupCommitDataBytes(table.getGroupCommitDataBytes());
    }

    private void httpStreamPutImpl(TStreamLoadPutRequest request, TStreamLoadPutResult result)
            throws UserException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive http stream put request: {}", ThriftLogHelper.requestForLog(request));
        }

        ConnectContext ctx = ConnectContext.get();

        if (Strings.isNullOrEmpty(request.getToken())) {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTbl(),
                    request.getUserIp(), PrivPredicate.LOAD);
        } else {
            checkTokenOrThrow(request.getToken());
        }
        if (request.isSetMemtableOnSinkNode()) {
            ctx.getSessionVariable().enableMemtableOnSinkNode = request.isMemtableOnSinkNode();
        } else {
            ctx.getSessionVariable().enableMemtableOnSinkNode = Config.stream_load_default_memtable_on_sink_node;
        }
        ctx.getSessionVariable().setGroupCommit(request.getGroupCommitMode());
        ctx.getSessionVariable().setEnableInsertStrict(false);
        if (request.isSetPartialUpdate() && !request.isPartialUpdate()) {
            ctx.getSessionVariable().setEnableUniqueKeyPartialUpdate(false);
        }
        try {
            HttpStreamParams httpStreamParams = initHttpStreamPlan(request, ctx);
            int loadStreamPerNode = 2;
            if (request.getStreamPerNode() > 0) {
                loadStreamPerNode = request.getStreamPerNode();
            }
            httpStreamParams.getParams().setLoadStreamPerNode(loadStreamPerNode);
            httpStreamParams.getParams().setTotalLoadStreams(loadStreamPerNode);
            httpStreamParams.getParams().setNumLocalSink(1);

            TransactionState txnState = Env.getCurrentGlobalTransactionMgr().getTransactionState(
                    httpStreamParams.getDb().getId(), httpStreamParams.getTxnId());
            if (txnState == null) {
                LOG.warn("Not found http stream related txn, txn id = {}", httpStreamParams.getTxnId());
            } else {
                TxnCoordinator txnCoord = txnState.getCoordinator();
                Backend backend = Env.getCurrentSystemInfo().getBackend(request.getBackendId());
                if (backend != null) {
                    // only modify txnCoord in memory, not write editlog yet.
                    txnCoord.sourceType = TxnSourceType.BE;
                    txnCoord.id = backend.getId();
                    txnCoord.ip = backend.getHost();
                    txnCoord.startTime = backend.getLastStartTime();
                    LOG.info("Change http stream related txn {} to coordinator {}",
                            httpStreamParams.getTxnId(), txnCoord);
                }
            }

            result.setPipelineParams(httpStreamParams.getParams());
            result.getPipelineParams().setDbName(httpStreamParams.getDb().getFullName());
            result.getPipelineParams().setTableName(httpStreamParams.getTable().getName());
            result.getPipelineParams().setTxnConf(new TTxnParams().setTxnId(httpStreamParams.getTxnId()));
            result.getPipelineParams().setImportLabel(httpStreamParams.getLabel());
            result.setDbId(httpStreamParams.getDb().getId());
            setHttpStreamLoadTableProperties(httpStreamParams, result);
            result.setWaitInternalGroupCommitFinish(Config.wait_internal_group_commit_finish);
        } catch (UserException e) {
            LOG.warn("exec sql error ({})", e.getClass().getSimpleName());
            throw e;
        } catch (Throwable e) {
            LOG.warn("exec sql error catch unknown result ({})", e.getClass().getSimpleName());
            throw new UserException("exec sql error catch unknown result." + e);
        }
    }

    @Override
    public TStatus snapshotLoaderReport(TSnapshotLoaderReportRequest request) throws TException {
        if (Env.getCurrentEnv().getBackupHandler().report(request.getTaskType(), request.getJobId(),
                request.getTaskId(), request.getFinishedNum(), request.getTotalNum())) {
            return new TStatus(TStatusCode.OK);
        }
        return new TStatus(TStatusCode.CANCELLED);
    }

    @Override
    public TFrontendReportAliveSessionResult getAliveSessions(TFrontendReportAliveSessionRequest request)
            throws TException {
        TFrontendReportAliveSessionResult result = new TFrontendReportAliveSessionResult();
        result.setStatus(TStatusCode.OK);
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get alive sessions request: {}", request);
        }

        Env env = Env.getCurrentEnv();
        if (env.isReady()) {
            if (request.getClusterId() != env.getClusterId()) {
                result.setStatus(TStatusCode.INVALID_ARGUMENT);
                result.setMsg("invalid cluster id: " + Env.getCurrentEnv().getClusterId());
            } else if (!request.getToken().equals(env.getToken())) {
                result.setStatus(TStatusCode.INVALID_ARGUMENT);
                result.setMsg("invalid token: " + Env.getCurrentEnv().getToken());
            } else {
                result.setMsg("success");
                result.setSessionIdList(env.getAllAliveSessionIds());
            }
        } else {
            result.setStatus(TStatusCode.ILLEGAL_STATE);
            result.setMsg("not ready");
        }
        return result;
    }

    @Override
    public TFrontendPingFrontendResult ping(TFrontendPingFrontendRequest request) throws TException {
        boolean isReady = Env.getCurrentEnv().isReady();
        TFrontendPingFrontendResult result = new TFrontendPingFrontendResult();
        // The following fields are required in thrift.
        // So must give them a default value to avoid "Required field xx was not present" error.
        result.setStatus(TFrontendPingFrontendStatusCode.OK);
        result.setMsg("");
        result.setQueryPort(0);
        result.setRpcPort(0);
        result.setReplayedJournalId(0);
        result.setVersion(Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH);
        if (isReady) {
            if (request.getClusterId() != Env.getCurrentEnv().getClusterId()) {
                result.setStatus(TFrontendPingFrontendStatusCode.FAILED);
                result.setMsg("invalid cluster id: " + Env.getCurrentEnv().getClusterId());
            }

            if (result.getStatus() == TFrontendPingFrontendStatusCode.OK) {
                // If the version of FE is too old, we need to ensure compatibility.
                if (request.getDeployMode() == null) {
                    LOG.warn("Couldn't find deployMode in heartbeat info, "
                            + "maybe you need upgrade FE master.");
                } else if (!request.getDeployMode().equals(Env.getCurrentEnv().getDeployMode())) {
                    result.setStatus(TFrontendPingFrontendStatusCode.FAILED);
                    result.setMsg("expected deployMode: "
                            + request.getDeployMode()
                            + ", but found deployMode: "
                            + Env.getCurrentEnv().getDeployMode());
                }
            }
            if (result.getStatus() == TFrontendPingFrontendStatusCode.OK) {
                if (!request.getToken().equals(Env.getCurrentEnv().getToken())) {
                    result.setStatus(TFrontendPingFrontendStatusCode.FAILED);
                    result.setMsg("invalid token: " + Env.getCurrentEnv().getToken());
                }
            }

            if (result.status == TFrontendPingFrontendStatusCode.OK) {
                // cluster id and token are valid, return replayed journal id
                long replayedJournalId = Env.getCurrentEnv().getReplayedJournalId();
                result.setMsg("success");
                result.setReplayedJournalId(replayedJournalId);
                result.setQueryPort(Config.query_port);
                result.setRpcPort(Config.rpc_port);
                result.setArrowFlightSqlPort(Config.arrow_flight_sql_port);
                result.setVersion(Version.DORIS_BUILD_VERSION + "-" + Version.DORIS_BUILD_SHORT_HASH);
                result.setLocalResourceGroup(Config.local_resource_group);
                result.setLastStartupTime(exeEnv.getStartupTime());
                result.setProcessUUID(exeEnv.getProcessUUID());
                if (exeEnv.getDiskInfos() != null) {
                    result.setDiskInfos(FeDiskInfo.toThrifts(exeEnv.getDiskInfos()));
                }
            }
        } else {
            result.setStatus(TFrontendPingFrontendStatusCode.FAILED);
            result.setMsg("not ready");
        }
        return result;
    }

    @Override
    public TStatus syncCloudVersion(TFrontendSyncCloudVersionRequest request)
            throws TException {
        TStatus status = new TStatus(TStatusCode.OK);
        if (Env.getCurrentEnv().isMaster()) {
            return status;
        }
        ((CloudEnv) (Env.getCurrentEnv())).getCloudFEVersionSynchronizer().syncVersionAsync(request);
        return status;
    }

    @Override
    public TFetchSchemaTableDataResult fetchSchemaTableData(TFetchSchemaTableDataRequest request) throws TException {
        try {
            if (!request.isSetSchemaTableName()) {
                return MetadataGenerator.errorResult("Fetch schema table name is not set");
            }
            // tvf queries
            if (request.getSchemaTableName() == TSchemaTableName.METADATA_TABLE) {
                return MetadataGenerator.getMetadataTable(request);
            } else {
                // database information_schema's tables
                return MetadataGenerator.getSchemaTableData(request);
            }
        } catch (Exception e) {
            LOG.warn("Failed to fetchSchemaTableData", e);
            return MetadataGenerator.errorResult(e.getMessage());
        }
    }

    @Override
    public TAcquireTimeBasedChangeReadFenceResult acquireTimeBasedChangeReadFence(
            TAcquireTimeBasedChangeReadFenceRequest request) throws TException {
        TAcquireTimeBasedChangeReadFenceResult result = new TAcquireTimeBasedChangeReadFenceResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            TimeBasedChangeVisibleWaiter.ChangeReadFence fence =
                    TimeBasedChangeVisibleWaiter.acquireFenceOnMaster(
                            request.getDbToTableIds(),
                            request.isSetEndTimestampMs() ? request.getEndTimestampMs() : null,
                            request.getTimeoutMs(), request.isWaitForTransactions(), request.isAllEndsExplicit());
            result.setCurrentTso(fence.getCurrentTso());
            result.setMaxJournalId(fence.getMaxJournalId());
            result.setCommittedTso(fence.getCommittedTso());
        } catch (IncrWindowNotReadyException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getDetailMessage());
            result.setWindowNotReady(new TIncrWindowNotReady(
                    e.getRequestedEndTimestampMs(), e.getCommittedTso(), e.getRetryAfterMs())
                    .setCurrentTso(e.getCurrentTso()).setErrorCode(e.getMysqlErrorCode().getCode())
                    .setTimeoutMs(e.getTimeoutMs()).setReason(e.getReason()));
        } catch (UserException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getDetailMessage());
        } catch (RuntimeException e) {
            LOG.warn("failed to acquire time-based change read fence", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private TNetworkAddress getClientAddr() {
        ThriftServerContext connectionContext = ThriftServerEventProcessor.getConnectionContext();
        // For NonBlockingServer, we can not get client ip.
        if (connectionContext != null) {
            return connectionContext.getClient();
        }
        return null;
    }

    private String getClientAddrAsString() {
        TNetworkAddress addr = getClientAddr();
        return addr == null ? "unknown" : addr.hostname;
    }

    @Override
    public TWaitingTxnStatusResult waitingTxnStatus(TWaitingTxnStatusRequest request) throws TException {
        TWaitingTxnStatusResult result = new TWaitingTxnStatusResult();
        result.setStatus(new TStatus());
        try {
            result = Env.getCurrentGlobalTransactionMgr().getWaitingTxnStatus(request);
            result.status.setStatusCode(TStatusCode.OK);
        } catch (TimeoutException e) {
            result.status.setStatusCode(TStatusCode.INCOMPLETE);
            result.status.addToErrorMsgs(e.getMessage());
        } catch (AnalysisException e) {
            result.status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            result.status.addToErrorMsgs(e.getMessage());
        }
        return result;
    }

    @Override
    public TInitExternalCtlMetaResult initExternalCtlMeta(TInitExternalCtlMetaRequest request) throws TException {
        if (request.isSetCatalogId() && request.isSetDbId()) {
            return initDb(request.catalogId, request.dbId);
        } else if (request.isSetCatalogId()) {
            return initCatalog(request.catalogId);
        } else {
            throw new TException("Catalog name is not set. Init failed.");
        }
    }

    private TInitExternalCtlMetaResult initCatalog(long catalogId) throws TException {
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogId);
        if (!(catalog instanceof ExternalCatalog)) {
            throw new TException("Only support forward ExternalCatalog init operation.");
        }
        TInitExternalCtlMetaResult result = new TInitExternalCtlMetaResult();
        try {
            ((ExternalCatalog) catalog).makeSureInitialized();
            result.setMaxJournalId(Env.getCurrentEnv().getMaxJournalId());
            result.setStatus(MasterCatalogExecutor.STATUS_OK);
        } catch (Throwable t) {
            LOG.warn("init catalog failed. catalog: {}", catalog.getName(), t);
            result.setStatus(Util.getRootCauseMessage(t));
        }
        return result;
    }

    private TInitExternalCtlMetaResult initDb(long catalogId, long dbId) throws TException {
        CatalogIf catalog = Env.getCurrentEnv().getCatalogMgr().getCatalog(catalogId);
        if (!(catalog instanceof ExternalCatalog)) {
            throw new TException("Only support forward ExternalCatalog init operation.");
        }
        DatabaseIf db = catalog.getDbNullable(dbId);
        if (db == null) {
            throw new TException("database " + dbId + " is null");
        }
        if (!(db instanceof ExternalDatabase)) {
            throw new TException("Only support forward ExternalDatabase init operation.");
        }

        TInitExternalCtlMetaResult result = new TInitExternalCtlMetaResult();
        try {
            ((ExternalDatabase) db).makeSureInitialized();
            result.setMaxJournalId(Env.getCurrentEnv().getMaxJournalId());
            result.setStatus(MasterCatalogExecutor.STATUS_OK);
        } catch (Throwable t) {
            LOG.warn("init database failed. catalog.database: {}", catalog.getName(), db.getFullName(), t);
            result.setStatus(Util.getRootCauseMessage(t));
        }
        return result;
    }

    @Override
    public TMySqlLoadAcquireTokenResult acquireToken() throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive acquire token request from client: {}", clientAddr);
        }
        TMySqlLoadAcquireTokenResult result = new TMySqlLoadAcquireTokenResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        try {
            String token = Env.getCurrentEnv().getTokenManager().acquireToken();
            result.setToken(token);
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    @Override
    public boolean checkToken(String token) {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive check token request from client: {}", clientAddr);
        }
        try {
            return Env.getCurrentEnv().getTokenManager().checkAuthToken(token);
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            return false;
        }
    }

    @Override
    public TCheckAuthResult checkAuth(TCheckAuthRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive auth request: {}, backend: {}", ThriftLogHelper.requestForLog(request), clientAddr);
        }

        TCheckAuthResult result = new TCheckAuthResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        // check account and password
        final String fullUserName = request.getUser();
        List<UserIdentity> currentUser = Lists.newArrayList();
        try {
            Env.getCurrentEnv().getAuth().checkPlainPassword(fullUserName, request.getUserIp(), request.getPasswd(),
                    currentUser);
        } catch (AuthenticationException e) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        Preconditions.checkState(currentUser.size() == 1);
        PrivPredicate predicate = getPrivPredicate(request.getPrivType());
        if (predicate == null) {
            return result;
        }
        // check privilege
        AccessControllerManager accessManager = Env.getCurrentEnv().getAccessManager();
        TPrivilegeCtrl privCtrl = request.getPrivCtrl();
        TPrivilegeHier privHier = privCtrl.getPrivHier();
        // Every name below is optional in the IDL and this is the one caller whose names come off the wire, so
        // a request naming none of what its hierarchy is about is refused here. An authorization source is
        // asked about an object, not about the absence of one: the sources answer that question by walking
        // names they were handed, so a missing one used to be read as "no match, so no" and is now a malformed
        // request - refused as one, rather than as a thrift-level failure out of a null name deep inside.
        String missing = missingPrivilegeName(privHier, privCtrl);
        if (missing != null) {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs("a " + privHier + " privilege check must name the " + missing
                    + ", but this request named none");
            return result;
        }
        if (privHier == TPrivilegeHier.GLOBAL) {
            if (!accessManager.checkGlobalPriv(currentUser.get(0), predicate)) {
                status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
                status.addToErrorMsgs("Global permissions error");
            }
        } else if (privHier == TPrivilegeHier.CATALOG) {
            if (!accessManager.checkCtlPriv(currentUser.get(0), privCtrl.getCtl(), predicate)) {
                status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
                status.addToErrorMsgs("Catalog permissions error");
            }
        } else if (privHier == TPrivilegeHier.DATABASE) {
            String fullDbName = privCtrl.getDb();
            if (!accessManager.checkDbPriv(currentUser.get(0), privCtrl.getCtl(), fullDbName,
                    predicate)) {
                status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
                status.addToErrorMsgs("Database permissions error");
            }
        } else if (privHier == TPrivilegeHier.TABLE) {
            String fullDbName = privCtrl.getDb();
            if (!accessManager.checkTblPriv(currentUser.get(0), privCtrl.getCtl(), fullDbName, privCtrl.getTbl(),
                    predicate)) {
                status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
                status.addToErrorMsgs("Table permissions error");
            }
        } else if (privHier == TPrivilegeHier.COLUMNS) {
            String fullDbName = privCtrl.getDb();

            try {
                accessManager.checkColumnsPriv(currentUser.get(0), InternalCatalog.INTERNAL_CATALOG_NAME, fullDbName,
                        privCtrl.getTbl(), privCtrl.getCols(),
                        predicate);
            } catch (UserException e) {
                status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
                status.addToErrorMsgs("Columns permissions error:" + e.getMessage());
            }
        } else if (privHier == TPrivilegeHier.RESOURSE) {
            if (!accessManager.checkResourcePriv(currentUser.get(0), privCtrl.getRes(), predicate)) {
                status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
                status.addToErrorMsgs("Resourse permissions error");
            }
        } else {
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs("Privilege control error");
        }
        return result;
    }

    /**
     * Which name a {@code checkAuth} request left out, or null when it named everything its hierarchy needs.
     *
     * <p>The {@code COLUMNS} branch is the one exception: it hard-codes the internal catalog, so a request
     * leaving {@code ctl} out is answered there rather than refused. Every other branch passes the name the
     * request carries straight through to a constructor that requires it.
     */
    private static String missingPrivilegeName(TPrivilegeHier privHier, TPrivilegeCtrl privCtrl) {
        if (privHier == null) {
            return null;
        }
        switch (privHier) {
            case CATALOG:
                return privCtrl.getCtl() == null ? "catalog" : null;
            case DATABASE:
                return privCtrl.getCtl() == null ? "catalog" : privCtrl.getDb() == null ? "database" : null;
            case TABLE:
                return privCtrl.getCtl() == null ? "catalog"
                        : privCtrl.getDb() == null ? "database" : privCtrl.getTbl() == null ? "table" : null;
            case COLUMNS:
                if (privCtrl.getDb() == null) {
                    return "database";
                }
                // The empty column list is refused by checkColumnsPriv itself, which says so in its own terms.
                return privCtrl.getTbl() == null ? "table" : null;
            case RESOURSE:
                return privCtrl.getRes() == null ? "resource" : null;
            default:
                return null;
        }
    }

    private PrivPredicate getPrivPredicate(TPrivilegeType privType) {
        if (privType == null) {
            return null;
        }
        switch (privType) {
            case SHOW:
                return PrivPredicate.SHOW;
            case SHOW_RESOURCES:
                return PrivPredicate.SHOW_RESOURCES;
            case GRANT:
                return PrivPredicate.GRANT;
            case ADMIN:
                return PrivPredicate.ADMIN;
            case LOAD:
                return PrivPredicate.LOAD;
            case ALTER:
                return PrivPredicate.ALTER;
            case USAGE:
                return PrivPredicate.USAGE;
            case CREATE:
                return PrivPredicate.CREATE;
            case ALL:
                return PrivPredicate.ALL;
            case OPERATOR:
                return PrivPredicate.OPERATOR;
            case DROP:
                return PrivPredicate.DROP;
            default:
                return null;
        }
    }

    @Override
    public TQueryStatsResult getQueryStats(TGetQueryStatsRequest request) throws TException {
        TQueryStatsResult result = new TQueryStatsResult();
        result.setStatus(new TStatus(TStatusCode.OK));
        if (!request.isSetType()) {
            TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs("type is not set");
            result.setStatus(status);
            return result;
        }
        try {
            switch (request.getType()) {
                case CATALOG: {
                    if (!request.isSetCatalog()) {
                        TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                        status.addToErrorMsgs("catalog is not set");
                        result.setStatus(status);
                    } else {
                        result.setSimpleResult(Env.getCurrentEnv().getQueryStats().getCatalogStats(request.catalog));
                    }
                    break;
                }
                case DATABASE: {
                    if (!request.isSetCatalog() || !request.isSetDb()) {
                        TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                        status.addToErrorMsgs("catalog or db is not set");
                        result.setStatus(status);
                        return result;
                    } else {
                        result.setSimpleResult(
                                Env.getCurrentEnv().getQueryStats().getDbStats(request.catalog, request.db));
                    }
                    break;
                }
                case TABLE: {
                    if (!request.isSetCatalog() || !request.isSetDb() || !request.isSetTbl()) {
                        TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                        status.addToErrorMsgs("catalog or db or table is not set");
                        result.setStatus(status);
                        return result;
                    } else {
                        Env.getCurrentEnv().getQueryStats().getTblStats(request.catalog, request.db, request.tbl)
                                .forEach((col, stat) -> {
                                    TTableQueryStats colunmStat = new TTableQueryStats();
                                    colunmStat.setField(col);
                                    colunmStat.setQueryStats(stat.first);
                                    colunmStat.setFilterStats(stat.second);
                                    result.addToTableStats(colunmStat);
                                });
                    }
                    break;
                }
                case TABLE_ALL: {
                    if (!request.isSetCatalog() || !request.isSetDb() || !request.isSetTbl()) {
                        TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                        status.addToErrorMsgs("catalog or db or table is not set");
                        result.setStatus(status);
                    } else {
                        result.setSimpleResult(Env.getCurrentEnv().getQueryStats()
                                .getTblAllStats(request.catalog, request.db, request.tbl));
                    }
                    break;
                }
                case TABLE_ALL_VERBOSE: {
                    if (!request.isSetCatalog() || !request.isSetDb() || !request.isSetTbl()) {
                        TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                        status.addToErrorMsgs("catalog or db or table is not set");
                        result.setStatus(status);
                    } else {
                        Env.getCurrentEnv().getQueryStats()
                                .getTblAllVerboseStats(request.catalog, request.db, request.tbl)
                                .forEach((indexName, indexStats) -> {
                                    TTableIndexQueryStats indexStat = new TTableIndexQueryStats();
                                    indexStat.setIndexName(indexName);
                                    indexStats.forEach((col, stat) -> {
                                        TTableQueryStats colunmStat = new TTableQueryStats();
                                        colunmStat.setField(col);
                                        colunmStat.setQueryStats(stat.first);
                                        colunmStat.setFilterStats(stat.second);
                                        indexStat.addToTableStats(colunmStat);
                                    });
                                    result.addToTableVerbosStats(indexStat);
                                });
                    }
                    break;
                }
                case TABLET: {
                    if (!request.isSetReplicaId()) {
                        TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                        status.addToErrorMsgs("Replica Id is not set");
                        result.setStatus(status);
                    } else {
                        Map<Long, Long> tabletStats = new HashMap<>();
                        tabletStats.put(request.getReplicaId(),
                                Env.getCurrentEnv().getQueryStats().getStats(request.getReplicaId()));
                        result.setTabletStats(tabletStats);
                    }
                    break;
                }
                case TABLETS: {
                    if (!request.isSetReplicaIds()) {
                        TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                        status.addToErrorMsgs("Replica Ids is not set");
                        result.setStatus(status);
                    } else {
                        Map<Long, Long> tabletStats = new HashMap<>();
                        QueryStats qs = Env.getCurrentEnv().getQueryStats();
                        for (long replicaId : request.getReplicaIds()) {
                            tabletStats.put(replicaId, qs.getStats(replicaId));
                        }
                        result.setTabletStats(tabletStats);
                    }
                    break;
                }
                default: {
                    TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
                    status.addToErrorMsgs("unknown type: " + request.getType());
                    result.setStatus(status);
                    break;
                }
            }
        } catch (UserException e) {
            TStatus status = new TStatus(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
            result.setStatus(status);
        }
        return result;
    }

    public TGetTabletReplicaInfosResult getTabletReplicaInfos(TGetTabletReplicaInfosRequest request) {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get replicas request: {}, backend: {}", request, clientAddr);
        }
        TGetTabletReplicaInfosResult result = new TGetTabletReplicaInfosResult();
        List<Long> tabletIds = request.getTabletIds();
        Map<Long, List<TReplicaInfo>> tabletReplicaInfos = Maps.newHashMap();
        String clusterId = "";
        if (Config.isCloudMode() && request.isSetWarmUpJobId()) {
            CloudWarmUpJob job = ((CloudEnv) Env.getCurrentEnv())
                    .getCacheHotspotMgr()
                    .getCloudWarmUpJob(request.getWarmUpJobId());
            if (job == null || job.isDone()) {
                LOG.info("warmup job {} is not running, notify caller BE {} to cancel job",
                        request.getWarmUpJobId(), clientAddr);
                // notify client to cancel this job
                result.setStatus(new TStatus(TStatusCode.CANCELLED));
                return result;
            }
            clusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                    .getCloudClusterIdByName(job.getDstClusterName());
            if (clusterId == null) {
                LOG.warn("cluster {} is not found, cannot get primary backend for warmup job {}",
                        job.getDstClusterName(), request.getWarmUpJobId());
                result.setTabletReplicaInfos(tabletReplicaInfos);
                result.setToken(Env.getCurrentEnv().getToken());
                result.setStatus(new TStatus(TStatusCode.OK));
                return result;
            }
        }
        for (Long tabletId : tabletIds) {
            if (DebugPointUtil.isEnable("getTabletReplicaInfos.returnEmpty")) {
                LOG.info("enable getTabletReplicaInfos.returnEmpty");
                continue;
            }
            List<TReplicaInfo> replicaInfos = Lists.newArrayList();
            List<Replica> replicas = Env.getCurrentEnv().getCurrentInvertedIndex()
                    .getReplicasByTabletId(tabletId);
            for (Replica replica : replicas) {
                if (!replica.isNormal() && !request.isSetWarmUpJobId()) {
                    LOG.warn("replica {} not normal", replica.getId());
                    continue;
                }
                List<Backend> backends;
                if (Config.isCloudMode()) {
                    CloudReplica cloudReplica = (CloudReplica) replica;
                    if (!request.isSetWarmUpJobId()) {
                        // Lazy fetch path: return primary + secondary BEs from all compute groups.
                        // This allows the BE to discover peer candidates across warehouses.
                        backends = cloudReplica.getAllPrimaryBes();
                        // Also collect secondary backends (may have cached data during primary failover)
                        backends.addAll(cloudReplica.getAllSecondaryBes());
                    } else {
                        // On the cloud, the PrimaryBackend of a tablet
                        // indicates the BE where the tablet is stably located,
                        // while the SecondBackend refers to a BE selected by a new hash when the PrimaryBackend
                        // is temporarily unavailable. Once the PrimaryBackend recovers,
                        // the system will switch back to using it. During the preheating phase,
                        // data needs to be synchronized downstream, which requires a stable BE,
                        // so the PrimaryBackend is used in this case.
                        Backend backend = cloudReplica.getPrimaryBackend(clusterId, true);
                        backends = Lists.newArrayList(backend);
                    }
                } else {
                    Backend backend = Env.getCurrentSystemInfo().getBackend(replica.getBackendIdWithoutException());
                    backends = Lists.newArrayList(backend);
                }
                for (Backend backend : backends) {
                    if (backend != null) {
                        TReplicaInfo replicaInfo = new TReplicaInfo();
                        replicaInfo.setHost(backend.getHost());
                        replicaInfo.setBePort(backend.getBePort());
                        replicaInfo.setHttpPort(backend.getHttpPort());
                        replicaInfo.setBrpcPort(backend.getBrpcPort());
                        replicaInfo.setReplicaId(replica.getId());
                        // Fill cloud_compute_group_id so BE can categorize candidates by compute group
                        if (Config.isCloudMode()) {
                            String beComputeGroupId = backend.getCloudClusterId();
                            if (beComputeGroupId != null && !beComputeGroupId.isEmpty()) {
                                replicaInfo.setCloudComputeGroupId(beComputeGroupId);
                            }
                        }
                        replicaInfos.add(replicaInfo);
                    }
                }
            }
            tabletReplicaInfos.put(tabletId, replicaInfos);
        }
        result.setTabletReplicaInfos(tabletReplicaInfos);
        result.setToken(Env.getCurrentEnv().getToken());
        result.setStatus(new TStatus(TStatusCode.OK));
        return result;
    }

    @Override
    public TAutoIncrementRangeResult getAutoIncrementRange(TAutoIncrementRangeRequest request) {
        String clientAddr = getClientAddrAsString();
        LOG.info("[auto-inc] receive getAutoIncrementRange request: {}, backend: {}", request, clientAddr);

        TAutoIncrementRangeResult result = new TAutoIncrementRangeResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            result.setMasterAddress(getMasterAddress());
            return result;
        }

        try {
            Env env = Env.getCurrentEnv();
            Database db = env.getInternalCatalog().getDbOrMetaException(request.getDbId());
            OlapTable olapTable = (OlapTable) db.getTableOrMetaException(request.getTableId(), TableType.OLAP);
            AutoIncrementGenerator autoIncrementGenerator = null;
            autoIncrementGenerator = olapTable.getAutoIncrementGenerator();
            long columnId = request.getColumnId();
            long length = request.getLength();
            Pair<Long, Long> range = autoIncrementGenerator.getAutoIncrementRange(columnId, length, -1);
            result.setStart(range.first);
            result.setLength(range.second);
        } catch (UserException e) {
            LOG.warn("[auto-inc] failed to get auto-increment range of db_id={}, table_id={}, column_id={}, errmsg={}",
                    request.getDbId(), request.getTableId(), request.getColumnId(), e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("[auto-inc] catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(e.getClass().getSimpleName() + ": " + Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    @Override
    public TMaxComputeBlockIdResult getMaxComputeBlockIdRange(TMaxComputeBlockIdRequest request) {
        String clientAddr = getClientAddrAsString();
        LOG.info("receive getMaxComputeBlockIdRange request: {}, backend: {}", request, clientAddr);

        TMaxComputeBlockIdResult result = new TMaxComputeBlockIdResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            result.setMasterAddress(getMasterAddress());
            return result;
        }

        try {
            Transaction transaction = Env.getCurrentEnv().getGlobalExternalTransactionInfoMgr()
                    .getTxnById(request.getTxnId());
            if (!(transaction instanceof WriteBlockAllocatingTransaction)) {
                throw new UserException("Transaction " + request.getTxnId()
                        + " is not a MaxCompute transaction");
            }

            long start = ((WriteBlockAllocatingTransaction) transaction).allocateWriteBlockRange(
                    request.getWriteSessionId(), request.getLength());
            result.setStart(start);
            result.setLength(request.getLength());
        } catch (UserException e) {
            LOG.warn("failed to allocate MaxCompute block_id, txnId={}, sessionId={}, errmsg={}",
                    request.getTxnId(), request.getWriteSessionId(), e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (RuntimeException e) {
            LOG.warn("failed to allocate MaxCompute block_id, txnId={}, sessionId={}, errmsg={}",
                    request.getTxnId(), request.getWriteSessionId(), e.getMessage(), e);
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        } catch (Throwable e) {
            LOG.warn("catch unknown result when allocating MaxCompute block_id.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(e.getClass().getSimpleName() + ": " + Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    public TGetBinlogResult getBinlog(TGetBinlogRequest request) throws TException {
        String clientAddr = getClientAddrAsString();

        TGetBinlogResult result = new TGetBinlogResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);

        boolean syncJournal = false;
        if (!Env.getCurrentEnv().isMaster()) {
            if (!request.isAllowFollowerRead()) {
                status.setStatusCode(TStatusCode.NOT_MASTER);
                status.addToErrorMsgs(NOT_MASTER_ERR_MSG);
                result.setMasterAddress(getMasterAddress());
                LOG.error("failed to get binlog: {}", NOT_MASTER_ERR_MSG);
                return result;
            }
            syncJournal = true;
        }

        try {
            /// Check all required arg: user, passwd, db, prev_commit_seq
            if (!request.isSetUser()) {
                throw new UserException("user is not set");
            }
            if (!request.isSetPasswd()) {
                throw new UserException("passwd is not set");
            }
            if (!request.isSetDb()) {
                throw new UserException("db is not set");
            }
            if (!request.isSetPrevCommitSeq()) {
                throw new UserException("prev_commit_seq is not set");
            }

            if (syncJournal) {
                ConnectContext ctx = new ConnectContext();
                ctx.setDatabase(request.getDb());
                ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(request.getUser(), "%"));
                ctx.setEnv(Env.getCurrentEnv());
                MasterOpExecutor executor = new MasterOpExecutor(ctx);
                executor.syncJournal();
            }

            result = getBinlogImpl(request, clientAddr);
        } catch (UserException e) {
            LOG.warn("failed to get binlog: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    private TGetBinlogResult getBinlogImpl(TGetBinlogRequest request, String clientIp) throws UserException {
        // step 1: check auth
        if (Strings.isNullOrEmpty(request.getToken())) {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTable(),
                    request.getUserIp(), PrivPredicate.SELECT);
        }

        // step 3: check database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db = env.getInternalCatalog().getDbNullable(fullDbName);
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new UserException("unknown database, database=" + dbName);
        }

        // step 4: fetch all tableIds
        // lookup tables && convert into tableIdList
        long tableId = -1;
        if (request.isSetTableId()) {
            tableId = request.getTableId();
        } else if (request.isSetTable()) {
            String tableName = request.getTable();
            Table table = db.getTableOrMetaException(tableName, TableType.OLAP);
            if (table == null) {
                throw new UserException("unknown table, table=" + tableName);
            }
            tableId = table.getId();
        }

        // step 6: get binlog
        long dbId = db.getId();
        TGetBinlogResult result = new TGetBinlogResult();
        result.setStatus(new TStatus(TStatusCode.OK));
        long prevCommitSeq = request.getPrevCommitSeq();
        long numAcquired = request.getNumAcquired();
        Pair<TStatus, List<TBinlog>> statusBinlogPair = env.getBinlogManager()
                .getBinlog(dbId, tableId, prevCommitSeq, numAcquired);
        TStatus status = statusBinlogPair.first;
        if (status != null && status.getStatusCode() != TStatusCode.OK) {
            result.setStatus(status);
            // TOO_OLD return first exist binlog
            if (status.getStatusCode() != TStatusCode.BINLOG_TOO_OLD_COMMIT_SEQ) {
                return result;
            }
        }
        List<TBinlog> binlogs = statusBinlogPair.second;
        if (binlogs != null) {
            result.setBinlogs(binlogs);
        }
        return result;
    }

    // getSnapshot
    public TGetSnapshotResult getSnapshot(TGetSnapshotRequest request) throws TException {
        String clientAddr = getClientAddrAsString();

        TGetSnapshotResult result = new TGetSnapshotResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            result = getSnapshotImpl(request, clientAddr);
        } catch (UserException e) {
            LOG.warn("failed to get snapshot info: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    // getSnapshotImpl
    private TGetSnapshotResult getSnapshotImpl(TGetSnapshotRequest request, String clientIp)
            throws UserException, IOException {
        // Step 1: Check all required arg: user, passwd, db, label_name, snapshot_name,
        // snapshot_type
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }
        if (!request.isSetLabelName()) {
            throw new UserException("label_name is not set");
        }
        if (!request.isSetSnapshotName()) {
            throw new UserException("snapshot_name is not set");
        }
        if (!request.isSetSnapshotType()) {
            throw new UserException("snapshot_type is not set");
        } else if (request.getSnapshotType() != TSnapshotType.LOCAL) {
            throw new UserException("snapshot_type is not LOCAL");
        }

        LOG.info("get snapshot info, user: {}, db: {}, label_name: {}, snapshot_name: {}, snapshot_type: {}",
                request.getUser(), request.getDb(), request.getLabelName(), request.getSnapshotName(),
                request.getSnapshotType());
        if (Strings.isNullOrEmpty(request.getToken())) {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTable(), clientIp, PrivPredicate.SELECT);
        }

        // Step 3: get snapshot
        String label = request.getLabelName();
        TGetSnapshotResult result = new TGetSnapshotResult();
        result.setStatus(new TStatus(TStatusCode.OK));
        Snapshot snapshot = Env.getCurrentEnv().getBackupHandler().getSnapshot(label);
        if (snapshot == null) {
            result.getStatus().setStatusCode(TStatusCode.SNAPSHOT_NOT_EXIST);
            result.getStatus().addToErrorMsgs(String.format("snapshot %s not exist", label));
        } else if (snapshot.isExpired()) {
            result.getStatus().setStatusCode(TStatusCode.SNAPSHOT_EXPIRED);
            result.getStatus().addToErrorMsgs(String.format("snapshot %s is expired", label));
        } else {
            long metaSize = snapshot.getMetaSize();
            long jobInfoSize = snapshot.getJobInfoSize();
            long snapshotSize = snapshot.getMetaSize() + snapshot.getJobInfoSize();
            if (metaSize + jobInfoSize >= Integer.MAX_VALUE && !request.isEnableCompress()) {
                String msg = String.format(
                        "Snapshot %s is too large (%d bytes > 2GB). Please enable compression to continue.",
                        label, snapshotSize);
                LOG.warn("get snapshot failed: {}", msg);
                result.getStatus().setStatusCode(TStatusCode.INTERNAL_ERROR);
                result.getStatus().addToErrorMsgs(msg);
                return result;
            }

            long expiredAt = snapshot.getExpiredAt();
            long commitSeq = snapshot.getCommitSeq();

            LOG.info("get snapshot info, snapshot: {}, meta size: {}, job info size: {}, "
                    + "expired at: {}, commit seq: {}", label, metaSize, jobInfoSize, expiredAt, commitSeq);
            if (request.isEnableCompress()) {
                byte[] meta = snapshot.getCompressedMeta();
                byte[] jobInfo = snapshot.getCompressedJobInfo();
                result.setMeta(meta);
                result.setJobInfo(jobInfo);
                result.setCompressed(true);
                if (LOG.isDebugEnabled()) {
                    LOG.debug("get snapshot info with compress, snapshot: {}, compressed meta "
                            + "size {}, compressed job info size {}", label, meta.length, jobInfo.length);
                }
            } else {
                result.setMeta(snapshot.getMeta());
                result.setJobInfo(snapshot.getJobInfo());
            }
            result.setExpiredAt(expiredAt);
            result.setCommitSeq(commitSeq);
        }

        return result;
    }

    // Restore Snapshot
    public TRestoreSnapshotResult restoreSnapshot(TRestoreSnapshotRequest request) throws TException {
        String clientAddr = getClientAddrAsString();

        TRestoreSnapshotResult result = new TRestoreSnapshotResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            result = restoreSnapshotImpl(request, clientAddr);
        } catch (UserException e) {
            LOG.warn("failed to get snapshot info: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    // restoreSnapshotImpl
    private TRestoreSnapshotResult restoreSnapshotImpl(TRestoreSnapshotRequest request, String clientIp)
            throws UserException {
        // Step 1: Check all required arg: user, passwd, db, label_name, repo_name,
        // meta, info
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }
        if (!request.isSetLabelName()) {
            throw new UserException("label_name is not set");
        }
        if (!request.isSetRepoName()) {
            throw new UserException("repo_name is not set");
        }
        if (!request.isSetMeta()) {
            throw new UserException("meta is not set");
        }
        if (!request.isSetJobInfo()) {
            throw new UserException("job_info is not set");
        }

        // Step 2: check auth
        if (Strings.isNullOrEmpty(request.getToken())) {
            checkDbPasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(), clientIp,
                    PrivPredicate.LOAD);
        }

        // Step 3: get snapshot
        TRestoreSnapshotResult result = new TRestoreSnapshotResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);

        LabelNameInfo label = new LabelNameInfo(request.getDb(), request.getLabelName());
        String repoName = request.getRepoName();
        Map<String, String> properties = request.getProperties();

        // Restore requires that all properties are known, so the old version of FE will not be able
        // to recognize the properties of the new version. Therefore, request parameters are used here
        // instead of directly putting them in properties to avoid compatibility issues of cross-version
        // synchronization.
        if (request.isCleanPartitions()) {
            properties.put(RestoreCommand.PROP_CLEAN_PARTITIONS, "true");
        }
        if (request.isCleanTables()) {
            properties.put(RestoreCommand.PROP_CLEAN_TABLES, "true");
        }
        if (request.isAtomicRestore()) {
            properties.put(RestoreCommand.PROP_ATOMIC_RESTORE, "true");
        }
        if (request.isForceReplace()) {
            properties.put(RestoreCommand.PROP_FORCE_REPLACE, "true");
        }

        List<TableRefInfo> tableRefs = new ArrayList<>();
        if (request.isSetTableRefs()) {
            for (TTableRef tTableRef : request.getTableRefs()) {
                tableRefs.add(new TableRefInfo(new TableNameInfo(tTableRef.getTable()),
                        tTableRef.getAliasName()));
            }
        }

        BackupMeta backupMeta;
        BackupJobInfo backupJobInfo;
        byte[] meta = request.getMeta();
        byte[] jobInfo = request.getJobInfo();
        if (Config.enable_restore_snapshot_rpc_compression && request.isCompressed()) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("decompress meta and job info, compressed meta size {}, compressed job info size {}",
                        meta.length, jobInfo.length);
            }
            try {
                Pair<BackupMeta, BackupJobInfo> pair = Snapshot.readFromCompressedBytes(meta, jobInfo);
                backupMeta = pair.first;
                backupJobInfo = pair.second;
            } catch (Exception e) {
                LOG.warn("decompress meta and job info failed", e);
                throw new UserException("decompress meta and job info failed", e);
            }
        } else if (Snapshot.isCompressed(meta, jobInfo)) {
            throw new UserException("The request is compressed, but the config "
                    + "`enable_restore_snapshot_rpc_compressed` is not enabled.");
        } else {
            try {
                Pair<BackupMeta, BackupJobInfo> pair = Snapshot.readFromBytes(meta, jobInfo);
                backupMeta = pair.first;
                backupJobInfo = pair.second;
            } catch (Exception e) {
                LOG.warn("deserialize meta and job info failed", e);
                throw new UserException("deserialize meta and job info failed", e);
            }
        }

        //instantiate RestoreCommand
        LabelNameInfo labelNameInfo = new LabelNameInfo(label.getDb(), label.getLabel());
        RestoreCommand restoreCommand = new RestoreCommand(labelNameInfo, repoName, tableRefs, properties, false);
        restoreCommand.setMeta(backupMeta);
        restoreCommand.setJobInfo(backupJobInfo);
        restoreCommand.setIsBeingSynced();
        LOG.debug("restore snapshot info, restoreCommand: {}", restoreCommand);
        try {
            ConnectContext ctx = new ConnectContext();
            String fullUserName = request.getUser();
            ctx.setCurrentUserIdentity(UserIdentity.createAnalyzedUserIdentWithIp(fullUserName, "%"));
            ctx.setThreadLocalInfo();
            restoreCommand.validate(ctx);
            Env.getCurrentEnv().getBackupHandler().process(restoreCommand);
        } catch (UserException e) {
            LOG.warn("failed to restore: {}, command: {}", e.getMessage(), restoreCommand, e);
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage() + ", command: " + restoreCommand);
        } catch (Throwable e) {
            LOG.warn("catch unknown result. command: {}", restoreCommand, e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()) + ", command: " + restoreCommand);
        } finally {
            ConnectContext.remove();
        }

        return result;
    }

    public TGetMasterTokenResult getMasterToken(TGetMasterTokenRequest request) throws TException {
        String clientAddr = getClientAddrAsString();

        TGetMasterTokenResult result = new TGetMasterTokenResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            checkPassword(request.getUser(), request.getPassword(), clientAddr);
            result.setToken(Env.getCurrentEnv().getToken());
        } catch (AuthenticationException e) {
            LOG.warn("failed to get master token: {}", e.getMessage());
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }

        return result;
    }

    // getBinlogLag
    public TGetBinlogLagResult getBinlogLag(TGetBinlogRequest request) throws TException {
        String clientAddr = getClientAddrAsString();

        TGetBinlogLagResult result = new TGetBinlogLagResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            result = getBinlogLagImpl(request, clientAddr);
        } catch (UserException e) {
            LOG.warn("failed to get binlog lag: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    private TGetBinlogLagResult getBinlogLagImpl(TGetBinlogRequest request, String clientIp) throws UserException {
        /// Check all required arg: user, passwd, db, prev_commit_seq
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }
        if (!request.isSetPrevCommitSeq()) {
            throw new UserException("prev_commit_seq is not set");
        }

        // step 1: check auth
        if (Strings.isNullOrEmpty(request.getToken())) {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTable(),
                    request.getUserIp(), PrivPredicate.SELECT);
        }

        // step 3: check database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db = env.getInternalCatalog().getDbNullable(fullDbName);
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new UserException("unknown database, database=" + dbName);
        }

        // step 4: fetch all tableIds
        // lookup tables && convert into tableIdList
        long tableId = -1;
        if (request.isSetTableId()) {
            tableId = request.getTableId();
        } else if (request.isSetTable()) {
            String tableName = request.getTable();
            Table table = db.getTableOrMetaException(tableName, TableType.OLAP);
            if (table == null) {
                throw new UserException("unknown table, table=" + tableName);
            }
            tableId = table.getId();
        }

        // step 6: get binlog
        long dbId = db.getId();
        TGetBinlogLagResult result = new TGetBinlogLagResult();
        result.setStatus(new TStatus(TStatusCode.OK));
        long prevCommitSeq = request.getPrevCommitSeq();

        Pair<TStatus, BinlogLagInfo> binlogLagInfo = env.getBinlogManager().getBinlogLag(dbId, tableId, prevCommitSeq);
        TStatus status = binlogLagInfo.first;
        if (status != null && status.getStatusCode() != TStatusCode.OK) {
            result.setStatus(status);
        }
        BinlogLagInfo lagInfo = binlogLagInfo.second;
        if (lagInfo != null) {
            result.setLag(lagInfo.getLag());
            result.setFirstCommitSeq(lagInfo.getFirstCommitSeq());
            result.setLastCommitSeq(lagInfo.getLastCommitSeq());
            result.setFirstBinlogTimestamp(lagInfo.getFirstCommitTs());
            result.setLastBinlogTimestamp(lagInfo.getLastCommitTs());
            result.setNextCommitSeq(lagInfo.getNextCommitSeq());
            result.setNextBinlogTimestamp(lagInfo.getNextCommitTs());
        }
        return result;
    }

    public TLockBinlogResult lockBinlog(TLockBinlogRequest request) throws TException {
        String clientAddr = getClientAddrAsString();

        TLockBinlogResult result = new TLockBinlogResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            result = lockBinlogImpl(request, clientAddr);
        } catch (UserException e) {
            LOG.warn("failed to lock binlog: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        }

        return result;
    }

    private TLockBinlogResult lockBinlogImpl(TLockBinlogRequest request, String clientIp) throws UserException {
        /// Check all required arg: user, passwd, db, prev_commit_seq
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }
        if (!request.isSetJobUniqueId()) {
            throw new UserException("job_unique_id is not set");
        }

        // step 1: check auth
        if (Strings.isNullOrEmpty(request.getToken())) {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTable(), clientIp, PrivPredicate.SELECT);
        }

        // step 3: check database
        Env env = Env.getCurrentEnv();
        String fullDbName = request.getDb();
        Database db = env.getInternalCatalog().getDbNullable(fullDbName);
        if (db == null) {
            String dbName = fullDbName;
            if (Strings.isNullOrEmpty(request.getCluster())) {
                dbName = request.getDb();
            }
            throw new UserException("unknown database, database=" + dbName);
        }

        // step 4: fetch all tableIds
        // lookup tables && convert into tableIdList
        long tableId = -1;
        if (request.isSetTableId()) {
            tableId = request.getTableId();
        } else if (request.isSetTable()) {
            String tableName = request.getTable();
            Table table = db.getTableOrMetaException(tableName, TableType.OLAP);
            if (table == null) {
                throw new UserException("unknown table, table=" + tableName);
            }
            tableId = table.getId();
        }

        // step 6: lock binlog
        long dbId = db.getId();
        String jobUniqueId = request.getJobUniqueId();
        long lockCommitSeq = -1L;
        if (request.isSetLockCommitSeq()) {
            lockCommitSeq = request.getLockCommitSeq();
        }
        Pair<TStatus, Long> statusSeqPair = env.getBinlogManager().lockBinlog(
                dbId, tableId, jobUniqueId, lockCommitSeq);
        TLockBinlogResult result = new TLockBinlogResult();
        result.setStatus(statusSeqPair.first);
        result.setLockedCommitSeq(statusSeqPair.second);
        return result;
    }

    @Override
    public TStatus updateStatsCache(TUpdateFollowerStatsCacheRequest request) throws TException {
        StatisticsCacheKey k = GsonUtils.GSON.fromJson(request.key, StatisticsCacheKey.class);
        ColStatsData data = GsonUtils.GSON.fromJson(request.colStatsData, ColStatsData.class);
        ColumnStatistic c = data.toColumnStatistic();
        if (c == ColumnStatistic.UNKNOWN) {
            Env.getCurrentEnv().getStatisticsCache().invalidateColumnStatsCache(k.catalogId, k.dbId, k.tableId,
                    k.idxId, k.colName);
        } else {
            Env.getCurrentEnv().getStatisticsCache().updateColStatsCache(
                    k.catalogId, k.dbId, k.tableId, k.idxId, k.colName, c);
        }
        // Return Ok anyway
        return new TStatus(TStatusCode.OK);
    }

    @Override
    public TStatus updatePlanStatsCache(TUpdatePlanStatsCacheRequest request) throws TException {
        PlanNodeAndHash key = GsonUtils.GSON.fromJson(request.key, PlanNodeAndHash.class);
        RecentRunsPlanStatistics data = GsonUtils.GSON.fromJson(request.planStatsData, RecentRunsPlanStatistics.class);
        Env.getCurrentEnv().getHboPlanStatisticsManager().getHboPlanStatisticsProvider()
                .updatePlanStats(key, data);
        return new TStatus(TStatusCode.OK);
    }

    @Override
    public TStatus invalidateStatsCache(TInvalidateFollowerStatsCacheRequest request) throws TException {
        InvalidateStatsTarget target = GsonUtils.GSON.fromJson(request.key, InvalidateStatsTarget.class);
        AnalysisManager analysisManager = Env.getCurrentEnv().getAnalysisManager();
        TableStatsMeta tableStats = analysisManager.findTableStatsStatus(target.tableId);
        PartitionNamesInfo partitionNames = null;
        if (target.partitions != null) {
            partitionNames = new PartitionNamesInfo(false, new ArrayList<>(target.partitions));
        }
        if (target.isTruncate) {
            analysisManager.submitAsyncDropStatsTask(target.catalogId, target.dbId,
                    target.tableId, partitionNames, false);
        } else {
            analysisManager.invalidateLocalStats(target.catalogId, target.dbId, target.tableId,
                    target.columns, tableStats, partitionNames);
        }
        return new TStatus(TStatusCode.OK);
    }

    @Override
    public TCreatePartitionResult createPartition(TCreatePartitionRequest request) throws TException {
        LOG.info("Receive create partition request: {}", request);
        long dbId = request.getDbId();
        long txnId = request.getTxnId();
        long tableId = request.getTableId();
        TCreatePartitionResult result = new TCreatePartitionResult();
        TStatus errorStatus = new TStatus(TStatusCode.RUNTIME_ERROR);
        if (!Env.getCurrentEnv().isMaster()) {
            errorStatus.setStatusCode(TStatusCode.NOT_MASTER);
            errorStatus.addToErrorMsgs(NOT_MASTER_ERR_MSG);
            LOG.warn("failed to createPartition: {}", NOT_MASTER_ERR_MSG);
            return result;
        }

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            errorStatus.setErrorMsgs(Lists.newArrayList(String.format("dbId=%d is not exists", dbId)));
            result.setStatus(errorStatus);
            LOG.warn("send create partition error status: {}", result);
            return result;
        }

        Table table = db.getTable(tableId).get();
        if (table == null) {
            errorStatus.setErrorMsgs(
                    (Lists.newArrayList(String.format("dbId=%d tableId=%d is not exists", dbId, tableId))));
            result.setStatus(errorStatus);
            LOG.warn("send create partition error status: {}", result);
            return result;
        }

        if (!(table instanceof OlapTable)) {
            errorStatus.setErrorMsgs(
                    Lists.newArrayList(String.format("dbId=%d tableId=%d is not olap table", dbId, tableId)));
            result.setStatus(errorStatus);
            LOG.warn("send create partition error status: {}", result);
            return result;
        }

        if (request.partitionValues == null) {
            errorStatus.setErrorMsgs(Lists.newArrayList("partitionValues should not null."));
            result.setStatus(errorStatus);
            LOG.warn("send create partition error status: {}", result);
            return result;
        }
        // Cache tablet location only when needed:
        // 1. From a requirement perspective: Only multi-instance ingestion may trigger inconsistent replica
        //    distribution issues due to concurrent createPartition RPCs.
        // 2. From a necessity perspective: For BE-initiated loads (e.g., stream load commit/abort from BE),
        //    if a BE crashes, the cache for the related transaction may remain in memory and cannot be cleaned up.
        //    So we skip caching for them.
        boolean needUseCache = false;
        boolean mockRebalance = false;
        if (request.isSetQueryId()) {
            Coordinator coordinator = QeProcessorImpl.INSTANCE.getCoordinator(request.getQueryId());
            if (coordinator != null) {
                // For single-instance imports (like stream load from FE), we don't need cache either
                // Only multi-instance imports need to ensure consistent tablet replica information
                // Coordinator may be null for stream load or other BE-initiated loads
                int instanceNum = coordinator.getCoordinatorContext().instanceNum.get();
                if (instanceNum > 1) {
                    needUseCache = true;
                }
                if (LOG.isDebugEnabled()) {
                    LOG.debug("needUseCache = : {}, instanceNum = {}", needUseCache, instanceNum);
                }
            }
        }

        if (DebugPointUtil.isEnable("FE.FrontendServiceImpl.createPartition.DisableCache")) {
            needUseCache = false;
        }

        if (DebugPointUtil.isEnable("FE.FrontendServiceImpl.createPartition.MockRebalance")) {
            DebugPoint debugPoint = DebugPointUtil.getDebugPoint(
                    "FE.FrontendServiceImpl.createPartition.MockRebalance");
            int currentExecuteNum = debugPoint.executeNum.incrementAndGet();
            if (LOG.isDebugEnabled()) {
                LOG.info("open MockRebalance, currentExecuteNum = {}", currentExecuteNum);
            }
            if (currentExecuteNum > 1) {
                mockRebalance = true;
            }
        }

        OlapTable olapTable = (OlapTable) table;
        if (olapTable.hasRowTtl()) {
            needUseCache = false;
        }
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        ArrayList<List<TNullableStringLiteral>> partitionValues = new ArrayList<>();
        for (int i = 0; i < request.partitionValues.size(); i++) {
            if (partitionInfo.getType() == PartitionType.RANGE && request.partitionValues.get(i).size() != 1) {
                errorStatus.setErrorMsgs(
                        Lists.newArrayList(
                                "Only support single partition of RANGE, partitionValues size should equal 1."));
                result.setStatus(errorStatus);
                LOG.warn("send create partition error status: {}", result);
                return result;
            }
            partitionValues.add(request.partitionValues.get(i));
        }
        Map<String, AddPartitionOp> addPartitionClauseMap;
        try {
            addPartitionClauseMap = PartitionExprUtil.getAddPartitionClauseFromPartitionValues(olapTable,
                    partitionValues, partitionInfo);
        } catch (AnalysisException ex) {
            errorStatus.setErrorMsgs(Lists.newArrayList(ex.getMessage()));
            result.setStatus(errorStatus);
            LOG.warn("send create partition error status: {}", result);
            return result;
        }

        Map<String, AddPartitionOp> createPartitionOps = new LinkedHashMap<>();
        Map<String, String> generatedToResolved = new LinkedHashMap<>();
        olapTable.readLock();
        try {
            int partitionNum = olapTable.getPartitionNum();
            Map<Range<PartitionKey>, String> plannedRanges = new HashMap<>();
            boolean rangePartition = partitionInfo.getType() == PartitionType.RANGE;
            for (Map.Entry<String, AddPartitionOp> entry : addPartitionClauseMap.entrySet()) {
                String generatedName = entry.getKey();
                AddPartitionOp addPartitionOp = entry.getValue();
                Range<PartitionKey> desiredRange = rangePartition
                        ? getFixedRangeFromAddPartitionOp(partitionInfo, addPartitionOp) : null;
                if (desiredRange != null) {
                    String resolvedName = findRangePartitionName(olapTable, partitionInfo, desiredRange);
                    if (resolvedName == null) {
                        resolvedName = plannedRanges.get(desiredRange);
                    }
                    if (resolvedName != null) {
                        generatedToResolved.put(generatedName, resolvedName);
                        continue;
                    }
                    String targetName = generatedName;
                    if (olapTable.checkPartitionNameExist(targetName)) {
                        targetName = allocateAutoPartitionName(olapTable, generatedName);
                        if (targetName == null) {
                            String errorMessage = "failed to allocate a free partition name for " + generatedName;
                            LOG.warn(errorMessage);
                            errorStatus.setErrorMsgs(Lists.newArrayList(errorMessage));
                            result.setStatus(errorStatus);
                            LOG.warn("send create partition error status: {}", result);
                            return result;
                        }
                    }
                    createPartitionOps.put(targetName, targetName.equals(generatedName)
                            ? addPartitionOp : addPartitionOp.withPartitionName(targetName));
                    plannedRanges.put(desiredRange, targetName);
                    generatedToResolved.put(generatedName, targetName);
                } else if (olapTable.checkPartitionNameExist(generatedName)) {
                    generatedToResolved.put(generatedName, generatedName);
                } else {
                    createPartitionOps.put(generatedName, addPartitionOp);
                    generatedToResolved.put(generatedName, generatedName);
                }
            }
            int newPartitionNum = createPartitionOps.size();
            long expectedPartitionNum = (long) partitionNum + newPartitionNum;
            int autoPartitionLimit = Config.max_auto_partition_num;
            if (expectedPartitionNum > autoPartitionLimit) {
                String errorMessage = String.format(
                        "partition numbers %d exceeded limit of variable max_auto_partition_num %d",
                        expectedPartitionNum, autoPartitionLimit);
                LOG.warn(errorMessage);
                errorStatus.setErrorMsgs(Lists.newArrayList(errorMessage));
                result.setStatus(errorStatus);
                LOG.warn("send create partition error status: {}", result);
                return result;
            }
        } finally {
            olapTable.readUnlock();
        }

        for (Map.Entry<String, AddPartitionOp> entry : new ArrayList<>(createPartitionOps.entrySet())) {
            try {
                createAutoPartition(db, olapTable, entry.getKey(), entry.getValue(), generatedToResolved);
            } catch (DdlException e) {
                LOG.warn(e);
                errorStatus.setErrorMsgs(
                        Lists.newArrayList(String.format("create partition failed. error:%s", e.getMessage())));
                result.setStatus(errorStatus);
                LOG.warn("send create partition error status: {}", result);
                return result;
            }
        }

        // build partition & tablets
        List<TTabletLocation> tablets = new ArrayList<>();
        List<TOlapTablePartition> partitions = Lists.newArrayList();
        Backend requestBackend = request.isSetBeEndpoint() ? resolveBeEndpoint(request.getBeEndpoint()) : null;
        long adaptiveBucketBeId = requestBackend != null ? requestBackend.getId() : -1L;
        TUniqueId queryId = request.isSetQueryId() ? request.getQueryId() : null;
        boolean enableAdaptiveRandomBucket = request.isSetEnableAdaptiveRandomBucket()
                && request.isEnableAdaptiveRandomBucket();
        boolean loadToSingleTablet = request.isSetLoadToSingleTablet() && request.isLoadToSingleTablet();
        final boolean hasBeEndpoint = request.isSetBeEndpoint();
        List<PartitionResultSnapshot> partitionSnapshots = new ArrayList<>();

        olapTable.readLock();
        try {
            // Retain the actual-count check for concurrent changes and configuration updates during creation.
            int partitionNum = olapTable.getPartitionNum();
            int autoPartitionLimit = Config.max_auto_partition_num;
            if (partitionNum > autoPartitionLimit) {
                String errorMessage = String.format(
                        "partition numbers %d exceeded limit of variable max_auto_partition_num %d",
                        partitionNum, autoPartitionLimit);
                LOG.warn(errorMessage);
                errorStatus.setErrorMsgs(Lists.newArrayList(errorMessage));
                result.setStatus(errorStatus);
                LOG.warn("send create partition error status: {}", result);
                return result;
            } else if (partitionNum > autoPartitionLimit * 8 / 10) {
                LOG.warn("Table {}.{} auto partition count {} is approaching limit {} (>80%)."
                            + " Consider increasing max_auto_partition_num.",
                        db.getFullName(), olapTable.getName(), partitionNum, autoPartitionLimit);
            }

            try {
                partitionSnapshots.addAll(snapshotPartitionResultsByName(olapTable,
                        new LinkedHashSet<>(generatedToResolved.values()),
                        loadToSingleTablet, enableAdaptiveRandomBucket, "auto partition"));
            } catch (UserException ex) {
                errorStatus.setErrorMsgs(Lists.newArrayList(ex.getMessage()));
                result.setStatus(errorStatus);
                LOG.warn("send create partition error status: {}", result);
                return result;
            }
        } finally {
            olapTable.readUnlock();
        }

        // Lazy: resolved on the first CloudTablet that needs it (skipped on cache-hit).
        String cachedClusterId = null;
        for (PartitionResultSnapshot partitionSnapshot : partitionSnapshots) {
            Partition partition = partitionSnapshot.partition;
            long partitionId = partitionSnapshot.partitionId;
            TOlapTablePartition tPartition = partitionSnapshot.tPartition;
            boolean cacheLoadTabletIdx = partitionSnapshot.cacheLoadTabletIdx;
            partitions.add(tPartition);
            // For thread safety, we preserve the tablet distribution information of each partition
            // before calling getOrSetAutoPartitionInfo, but not check the partition first
            List<TTabletLocation> partitionTablets = new ArrayList<>();
            AtomicLong cachedLoadTabletIdx = new AtomicLong(-1);
            if (needUseCache
                    && Env.getCurrentGlobalTransactionMgr().getAutoPartitionCacheMgr()
                            .getAutoPartitionInfo(txnId, partitionId, partitionTablets, cachedLoadTabletIdx)) {
                if (cacheLoadTabletIdx) {
                    tPartition.setLoadTabletIdx(cachedLoadTabletIdx.get());
                }
                assignAdaptiveBucketToPartition(tPartition, partitionTablets, adaptiveBucketBeId, tableId, queryId,
                        enableAdaptiveRandomBucket);
                // fast path, if cached
                tablets.addAll(partitionTablets);
                continue;
            }
            if (cacheLoadTabletIdx) {
                try {
                    int tabletIndex = Env.getCurrentEnv().getTabletLoadIndexRecorderMgr()
                            .getCurrentTabletLoadIndex(dbId, olapTable.getId(), partition);
                    tPartition.setLoadTabletIdx(tabletIndex);
                } catch (UserException ex) {
                    errorStatus.setErrorMsgs(Lists.newArrayList(ex.getMessage()));
                    result.setStatus(errorStatus);
                    LOG.warn("send create partition error status: {}", result);
                    return result;
                }
            }
            int quorum = partitionSnapshot.quorum;
            for (TabletLocationSnapshot tabletSnapshot : partitionSnapshot.tablets) {
                Tablet tablet = tabletSnapshot.tablet;
                // we should ensure the replica backend is alive
                // otherwise, there will be a 'unknown node id, id=xxx' error for stream load
                // BE id -> path hash
                Multimap<Long, Long> bePathsMap;
                try {
                    if (tablet instanceof CloudTablet) {
                        CloudTablet cloudTablet = (CloudTablet) tablet;
                        if (hasBeEndpoint) {
                            bePathsMap = cloudTablet.getNormalReplicaBackendPathMap(request.be_endpoint);
                        } else {
                            if (cachedClusterId == null) {
                                cachedClusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                                        .getCurrentClusterId();
                            }
                            bePathsMap = cloudTablet.getNormalReplicaBackendPathMapByClusterId(cachedClusterId);
                        }
                    } else if (tabletSnapshot.isChangelog()) {
                        bePathsMap = OlapTableSink.getChangelogColocatedReplicaBackendPathMap(
                                tabletSnapshot.changelogBaseTablet, tablet);
                    } else {
                        bePathsMap = tablet.getNormalReplicaBackendPathMap();
                    }
                } catch (UserException ex) {
                    errorStatus.setErrorMsgs(Lists.newArrayList(ex.getMessage()));
                    result.setStatus(errorStatus);
                    LOG.warn("send create partition error status: {}", result);
                    return result;
                }
                if (bePathsMap.keySet().size() < quorum) {
                    LOG.warn("auto go quorum exception");
                }
                partitionTablets.add(tabletSnapshot.createLocation(
                        Lists.newArrayList(bePathsMap.keySet())));
            }

            // Simulate tablet location changes between retries for idempotence tests.
            if (mockRebalance) {
                List<Long> allBeIds = Env.getCurrentSystemInfo().getAllBackendIds(false);
                for (TTabletLocation oldTablet : partitionTablets) {
                    List<Long> curBeIds = oldTablet.getNodeIds();
                    Long curBeId = curBeIds.get(0);
                    for (Long beId : allBeIds) {
                        if (beId != curBeId) {
                            if (LOG.isDebugEnabled()) {
                                LOG.info("Mock rebalance: modify first tablet={}, beId={} => newBeId={}",
                                        oldTablet.getTabletId(), curBeId, beId);
                            }
                            oldTablet.setNodeIds(Lists.newArrayList(beId));
                            break;
                        }
                    }
                }
            }

            if (needUseCache) {
                long loadTabletIdx = cacheLoadTabletIdx ? tPartition.getLoadTabletIdx() : -1;
                long cachedTabletIdx = Env.getCurrentGlobalTransactionMgr().getAutoPartitionCacheMgr()
                        .getOrSetAutoPartitionInfo(txnId, partitionId, partitionTablets, loadTabletIdx);
                if (cacheLoadTabletIdx) {
                    tPartition.setLoadTabletIdx(cachedTabletIdx);
                }
            }
            assignAdaptiveBucketToPartition(tPartition, partitionTablets, adaptiveBucketBeId, tableId, queryId,
                    enableAdaptiveRandomBucket);

            tablets.addAll(partitionTablets);
        }

        result.setPartitions(partitions);
        result.setTablets(tablets);

        // build nodes
        List<TNodeInfo> nodeInfos = Lists.newArrayList();
        SystemInfoService systemInfoService = Env.getCurrentSystemInfo();
        for (Long id : systemInfoService.getAllBackendByCurrentCluster(false)) {
            Backend backend = systemInfoService.getBackend(id);
            nodeInfos.add(new TNodeInfo(backend.getId(), 0, backend.getHost(), backend.getBrpcPort()));
        }
        result.setNodes(nodeInfos);
        result.setStatus(new TStatus(TStatusCode.OK));
        if (LOG.isDebugEnabled()) {
            LOG.debug("send create partition result: {}", result);
        }
        return result;
    }

    @Override
    public TReplacePartitionResult replacePartition(TReplacePartitionRequest request) throws TException {
        LOG.info("Receive replace partition request: {}", request);
        long dbId = request.getDbId();
        long tableId = request.getTableId();
        List<Long> reqPartitionIds = request.getPartitionIds();
        long taskGroupId = request.getOverwriteGroupId();
        TReplacePartitionResult result = new TReplacePartitionResult();

        TStatus errorStatus = new TStatus(TStatusCode.RUNTIME_ERROR);
        if (!Env.getCurrentEnv().isMaster()) {
            errorStatus.setStatusCode(TStatusCode.NOT_MASTER);
            errorStatus.addToErrorMsgs(NOT_MASTER_ERR_MSG);
            LOG.warn("failed to replace Partition: {}", NOT_MASTER_ERR_MSG);
            return result;
        }

        Database db = Env.getCurrentEnv().getInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            errorStatus.setErrorMsgs(Lists.newArrayList(String.format("dbId=%d is not exists", dbId)));
            result.setStatus(errorStatus);
            LOG.warn("send replace partition error status: {}", result);
            return result;
        }

        Table table = db.getTable(tableId).get();
        if (table == null) {
            errorStatus.setErrorMsgs(
                    (Lists.newArrayList(String.format("dbId=%d tableId=%d is not exists", dbId, tableId))));
            result.setStatus(errorStatus);
            LOG.warn("send replace partition error status: {}", result);
            return result;
        }

        if (!(table instanceof OlapTable)) {
            errorStatus.setErrorMsgs(
                    Lists.newArrayList(String.format("dbId=%d tableId=%d is not olap table", dbId, tableId)));
            result.setStatus(errorStatus);
            LOG.warn("send replace partition error status: {}", result);
            return result;
        }

        OlapTable olapTable = (OlapTable) table;
        // Cache tablet location only when needed:
        // 1. From a requirement perspective: Only multi-instance ingestion may trigger inconsistent replica
        //    distribution issues due to concurrent replacePartition RPCs.
        // 2. From a necessity perspective: For BE-initiated loads (e.g., stream load commit/abort from BE),
        //    if a BE crashes, the cache for the related transaction may remain in memory and cannot be cleaned up.
        //    So we skip caching for them.
        boolean needUseCache = false;
        boolean mockRebalance = false;
        long txnId = 0;
        if (request.isSetQueryId()) {
            Coordinator coordinator = QeProcessorImpl.INSTANCE.getCoordinator(request.getQueryId());
            if (coordinator != null) {
                // For single-instance imports (like stream load from FE), we don't need cache either
                // Only multi-instance imports need to ensure consistent tablet replica information
                // Coordinator may be null for stream load or other BE-initiated loads
                int instanceNum = coordinator.getCoordinatorContext().instanceNum.get();
                if (instanceNum > 1) {
                    needUseCache = true;
                    txnId = coordinator.getTxnId();
                }
            }
        }

        if (olapTable.hasRowTtl()) {
            needUseCache = false;
        }

        if (DebugPointUtil.isEnable("FE.FrontendServiceImpl.replacePartition.DisableCache")) {
            needUseCache = false;
        }

        if (DebugPointUtil.isEnable("FE.FrontendServiceImpl.replacePartition.MockRebalance")) {
            DebugPoint debugPoint = DebugPointUtil.getDebugPoint(
                    "FE.FrontendServiceImpl.replacePartition.MockRebalance");
            int currentExecuteNum = debugPoint.executeNum.incrementAndGet();
            if (LOG.isDebugEnabled()) {
                LOG.info("open MockRebalance, currentExecuteNum = {}", currentExecuteNum);
            }
            if (currentExecuteNum > 1) {
                mockRebalance = true;
            }
        }

        Backend requestBackend = request.isSetBeEndpoint() ? resolveBeEndpoint(request.getBeEndpoint()) : null;
        long adaptiveBucketBeId = requestBackend != null ? requestBackend.getId() : -1L;
        TUniqueId queryId = request.isSetQueryId() ? request.getQueryId() : null;
        boolean enableAdaptiveRandomBucket = request.isSetEnableAdaptiveRandomBucket()
                && request.isEnableAdaptiveRandomBucket();
        boolean loadToSingleTablet = request.isSetLoadToSingleTablet() && request.isLoadToSingleTablet();
        final boolean replaceHasBeEndpoint = request.isSetBeEndpoint();

        InsertOverwriteManager overwriteManager = Env.getCurrentEnv().getInsertOverwriteManager();
        ReentrantLock taskLock = overwriteManager.getLock(taskGroupId);
        if (taskLock == null) {
            errorStatus.setErrorMsgs(Lists
                    .newArrayList(new String("cannot find task group " + taskGroupId + ", maybe already failed.")));
            result.setStatus(errorStatus);
            LOG.warn("send create partition error status: {}", result);
            return result;
        }

        ArrayList<Long> resultPartitionIds = new ArrayList<>(); // [1 2 5 6] -> [7 8 5 6]
        ArrayList<Long> pendingPartitionIds = new ArrayList<>(); // pending: [1 2]
        ArrayList<Long> newPartitionIds = new ArrayList<>(); // requested temp partition ids. for [7 8]
        boolean needReplace = false;
        List<PartitionResultSnapshot> partitionSnapshots = new ArrayList<>();
        try {
            taskLock.lock();
            // double check lock. maybe taskLock is not null, but has been removed from the Map. means the task failed.
            if (overwriteManager.getLock(taskGroupId) == null) {
                errorStatus.setErrorMsgs(Lists
                        .newArrayList(new String("cannot find task group " + taskGroupId + ", maybe already failed.")));
                result.setStatus(errorStatus);
                LOG.warn("send create partition error status: {}", result);
                return result;
            }

            // we dont lock the table. other thread in this txn will be controled by taskLock.
            // if we have already replaced, dont do it again, but acquire the recorded new partition directly.
            // if not by this txn, just let it fail naturally is ok.
            needReplace = overwriteManager.tryReplacePartitionIds(taskGroupId, reqPartitionIds, resultPartitionIds);
            // request: [1 2 3 4] result: [1 2 5 6] means ONLY 1 and 2 need replace.
            if (needReplace) {
                // names for [1 2]. if another txn dropped origin partitions, we will fail here. return the exception.
                // that's reasonable because we want iot-auto-detect txn has as less impact as possible. so only when we
                // detected the conflict in this RPC, we will fail the txn. it allows more concurrent transactions.
                List<String> pendingPartitionNames = olapTable.getEqualPartitionNames(reqPartitionIds,
                                resultPartitionIds);
                for (String name : pendingPartitionNames) {
                    pendingPartitionIds.add(olapTable.getPartition(name).getId()); // put [1 2]
                }

                // names for [7 8]
                List<String> newTempNames = InsertOverwriteUtil
                        .generateTempPartitionNames(pendingPartitionNames);
                // a task means one time insert overwrite
                long taskId = overwriteManager.registerTask(dbId, tableId, newTempNames);
                overwriteManager.registerTaskInGroup(taskGroupId, taskId);
                InsertOverwriteUtil.addTempPartitions(olapTable, pendingPartitionNames, newTempNames);
                // now temp partitions are bumped up and use new names. we get their ids and record them.
                for (String newPartName : newTempNames) {
                    newPartitionIds.add(olapTable.getPartition(newPartName).getId()); // put [7 8]
                }
                overwriteManager.recordPartitionPairs(taskGroupId, pendingPartitionIds, newPartitionIds);

                if (LOG.isDebugEnabled()) {
                    LOG.debug("partition replacement: ");
                    for (int i = 0; i < pendingPartitionIds.size(); i++) {
                        LOG.debug("[" + pendingPartitionIds.get(i) + " - " + pendingPartitionNames.get(i) + ", "
                                + newPartitionIds.get(i) + " - " + newTempNames.get(i) + "], ");
                    }
                }
            }

            // result: [1 2 5 6], make it [7 8 5 6]
            int idx = 0;
            if (needReplace) {
                for (int i = 0; i < reqPartitionIds.size(); i++) {
                    if (reqPartitionIds.get(i).equals(resultPartitionIds.get(i))) {
                        resultPartitionIds.set(i, newPartitionIds.get(idx++));
                    }
                }
            }
            if (idx != newPartitionIds.size()) {
                errorStatus.addToErrorMsgs("changed partition number " + idx + " is not correct");
                result.setStatus(errorStatus);
                LOG.warn("send create partition error status: {}", result);
                return result;
            }

            olapTable.readLock();
            try {
                partitionSnapshots.addAll(snapshotPartitionResultsById(olapTable, resultPartitionIds,
                        loadToSingleTablet, enableAdaptiveRandomBucket, "replace partition"));
            } finally {
                olapTable.readUnlock();
            }
        } catch (UserException | RuntimeException ex) {
            errorStatus.setErrorMsgs(Lists.newArrayList(ex.getMessage()));
            result.setStatus(errorStatus);
            LOG.warn("send create partition error status: {}", result);
            return result;
        } finally {
            taskLock.unlock();
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("replace partition origin ids: ["
                    + String.join(", ", reqPartitionIds.stream().map(String::valueOf).collect(Collectors.toList()))
                    + ']');
            LOG.debug("replace partition result ids: ["
                    + String.join(", ", resultPartitionIds.stream().map(String::valueOf).collect(Collectors.toList()))
                    + ']');
        }

        // build partition & tablets. now all partitions in allReqPartNames are replaced an recorded.
        // so they won't be changed again. if other transaction changing it. just let it fail.
        List<TOlapTablePartition> partitions = new ArrayList<>();
        List<TTabletLocation> tablets = new ArrayList<>();
        // Lazy: resolved on the first CloudTablet that needs it.
        String replaceCachedClusterId = null;
        for (PartitionResultSnapshot partitionSnapshot : partitionSnapshots) {
            Partition partition = partitionSnapshot.partition;
            long partitionId = partitionSnapshot.partitionId;
            TOlapTablePartition tPartition = partitionSnapshot.tPartition;
            boolean cacheLoadTabletIdx = partitionSnapshot.cacheLoadTabletIdx;
            partitions.add(tPartition);
            // For thread safety, we preserve the tablet distribution information of each partition
            // before calling getOrSetAutoPartitionInfo, but not check the partition first
            List<TTabletLocation> partitionTablets = new ArrayList<>();
            // tablet
            AtomicLong cachedLoadTabletIdx = new AtomicLong(-1);
            if (needUseCache && txnId != 0
                    && Env.getCurrentGlobalTransactionMgr().getAutoPartitionCacheMgr()
                            .getAutoPartitionInfo(txnId, partitionId, partitionTablets, cachedLoadTabletIdx)) {
                if (cacheLoadTabletIdx) {
                    tPartition.setLoadTabletIdx(cachedLoadTabletIdx.get());
                }
                assignAdaptiveBucketToPartition(tPartition, partitionTablets, adaptiveBucketBeId, tableId, queryId,
                        enableAdaptiveRandomBucket);
                // fast path, if cached
                tablets.addAll(partitionTablets);
                continue;
            }
            if (cacheLoadTabletIdx) {
                try {
                    int tabletIndex = Env.getCurrentEnv().getTabletLoadIndexRecorderMgr()
                            .getCurrentTabletLoadIndex(dbId, olapTable.getId(), partition);
                    tPartition.setLoadTabletIdx(tabletIndex);
                } catch (UserException ex) {
                    errorStatus.setErrorMsgs(Lists.newArrayList(ex.getMessage()));
                    result.setStatus(errorStatus);
                    LOG.warn("send replace partition error status: {}", result);
                    return result;
                }
            }
            int quorum = partitionSnapshot.quorum;
            for (TabletLocationSnapshot tabletSnapshot : partitionSnapshot.tablets) {
                Tablet tablet = tabletSnapshot.tablet;
                // we should ensure the replica backend is alive
                // otherwise, there will be a 'unknown node id, id=xxx' error for stream load
                // BE id -> path hash
                Multimap<Long, Long> bePathsMap;
                try {
                    if (tablet instanceof CloudTablet) {
                        CloudTablet cloudTablet = (CloudTablet) tablet;
                        if (replaceHasBeEndpoint) {
                            bePathsMap = cloudTablet.getNormalReplicaBackendPathMap(request.be_endpoint);
                        } else {
                            if (replaceCachedClusterId == null) {
                                replaceCachedClusterId = ((CloudSystemInfoService) Env.getCurrentSystemInfo())
                                        .getCurrentClusterId();
                            }
                            bePathsMap = cloudTablet
                                    .getNormalReplicaBackendPathMapByClusterId(replaceCachedClusterId);
                        }
                    } else if (tabletSnapshot.isChangelog()) {
                        bePathsMap = OlapTableSink.getChangelogColocatedReplicaBackendPathMap(
                                tabletSnapshot.changelogBaseTablet, tablet);
                    } else {
                        bePathsMap = tablet.getNormalReplicaBackendPathMap();
                    }
                } catch (UserException ex) {
                    errorStatus.setErrorMsgs(Lists.newArrayList(ex.getMessage()));
                    result.setStatus(errorStatus);
                    LOG.warn("send replace partition error status: {}", result);
                    return result;
                }
                if (bePathsMap.keySet().size() < quorum) {
                    LOG.warn("auto go quorum exception");
                }
                partitionTablets.add(tabletSnapshot.createLocation(
                        Lists.newArrayList(bePathsMap.keySet())));
            }

            // Simulate tablet location changes between retries for idempotence tests.
            if (mockRebalance) {
                List<Long> allBeIds = Env.getCurrentSystemInfo().getAllBackendIds(false);
                for (TTabletLocation oldTablet : partitionTablets) {
                    List<Long> curBeIds = oldTablet.getNodeIds();
                    Long curBeId = curBeIds.get(0);
                    for (Long beId : allBeIds) {
                        if (beId != curBeId) {
                            if (LOG.isDebugEnabled()) {
                                LOG.info("Mock rebalance: modify first tablet={}, beId={} => newBeId={}",
                                        oldTablet.getTabletId(), curBeId, beId);
                            }
                            oldTablet.setNodeIds(Lists.newArrayList(beId));
                            break;
                        }
                    }
                }
            }

            if (DebugPointUtil.isEnable("FE.FrontendServiceImpl.replacePartition.DisableCache")) {
                needUseCache = false;
            }

            if (needUseCache) {
                long loadTabletIdx = cacheLoadTabletIdx ? tPartition.getLoadTabletIdx() : -1;
                long cachedTabletIdx = Env.getCurrentGlobalTransactionMgr().getAutoPartitionCacheMgr()
                        .getOrSetAutoPartitionInfo(txnId, partitionId, partitionTablets, loadTabletIdx);
                if (cacheLoadTabletIdx) {
                    tPartition.setLoadTabletIdx(cachedTabletIdx);
                }
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Cache auto partition info, txnId: {}, partitionId: {}, "
                            + "tablets: {}", txnId, partitionId, partitionTablets.size());
                }
            }
            assignAdaptiveBucketToPartition(tPartition, partitionTablets, adaptiveBucketBeId, tableId, queryId,
                    enableAdaptiveRandomBucket);

            tablets.addAll(partitionTablets);
        }

        result.setPartitions(partitions);
        result.setTablets(tablets);

        // build nodes
        List<TNodeInfo> nodeInfos = Lists.newArrayList();
        SystemInfoService systemInfoService = Env.getCurrentSystemInfo();
        for (Long id : systemInfoService.getAllBackendByCurrentCluster(false)) {
            Backend backend = systemInfoService.getBackend(id);
            nodeInfos.add(new TNodeInfo(backend.getId(), 0, backend.getHost(), backend.getBrpcPort()));
        }
        result.setNodes(nodeInfos);

        // successfully return
        result.setStatus(new TStatus(TStatusCode.OK));
        if (LOG.isDebugEnabled()) {
            LOG.debug("send replace partition result: {}", result);
        }
        return result;
    }

    private static final class PartitionResultSnapshot {
        private final Partition partition;
        private final long partitionId;
        private final TOlapTablePartition tPartition;
        private final List<TabletLocationSnapshot> tablets;
        private final int quorum;
        private final boolean cacheLoadTabletIdx;

        private PartitionResultSnapshot(Partition partition, long partitionId,
                TOlapTablePartition tPartition, List<TabletLocationSnapshot> tablets, int quorum,
                boolean cacheLoadTabletIdx) {
            this.partition = partition;
            this.partitionId = partitionId;
            this.tPartition = tPartition;
            this.tablets = tablets;
            this.quorum = quorum;
            this.cacheLoadTabletIdx = cacheLoadTabletIdx;
        }
    }

    private static final class TabletLocationSnapshot {
        private final Tablet tablet;
        private final Tablet changelogBaseTablet;

        private TabletLocationSnapshot(Tablet tablet, Tablet changelogBaseTablet) {
            this.tablet = tablet;
            this.changelogBaseTablet = changelogBaseTablet;
        }

        private boolean isChangelog() {
            return changelogBaseTablet != null;
        }

        private TTabletLocation createLocation(List<Long> nodeIds) {
            TTabletLocation location = new TTabletLocation(tablet.getId(), nodeIds);
            if (isChangelog()) {
                location.setBaseTabletId(changelogBaseTablet.getId());
            }
            return location;
        }
    }

    private static final int MAX_AUTO_PARTITION_CREATE_RETRY = 5;

    private static void createAutoPartition(Database db, OlapTable olapTable, String initialName,
            AddPartitionOp addPartitionOp, Map<String, String> generatedToResolved) throws DdlException {
        String targetName = initialName;
        AddPartitionOp op = addPartitionOp;
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        Range<PartitionKey> desiredRange = partitionInfo.getType() == PartitionType.RANGE
                ? getFixedRangeFromAddPartitionOp(partitionInfo, op) : null;
        for (int attempt = 0; attempt < MAX_AUTO_PARTITION_CREATE_RETRY; attempt++) {
            try {
                Env.getCurrentEnv().addPartition(db, olapTable.getName(), op, false, 0, true, null, true);
            } catch (DdlException e) {
                if (desiredRange != null) {
                    olapTable.readLock();
                    try {
                        String concurrentName = findRangePartitionName(olapTable,
                                olapTable.getPartitionInfo(), desiredRange);
                        if (concurrentName != null) {
                            remapResolvedPartitionName(generatedToResolved, targetName, concurrentName);
                            return;
                        }
                    } finally {
                        olapTable.readUnlock();
                    }
                }
                throw e;
            }
            if (desiredRange == null) {
                return;
            }
            olapTable.readLock();
            try {
                String rangeName = findRangePartitionName(olapTable,
                        olapTable.getPartitionInfo(), desiredRange);
                if (rangeName != null) {
                    if (!rangeName.equals(targetName)) {
                        remapResolvedPartitionName(generatedToResolved, targetName, rangeName);
                    }
                    return;
                }
                String nextName = allocateAutoPartitionName(olapTable, targetName);
                if (nextName == null) {
                    throw new DdlException("failed to allocate a free partition name for " + targetName);
                }
                remapResolvedPartitionName(generatedToResolved, targetName, nextName);
                targetName = nextName;
                op = op.withPartitionName(targetName);
            } finally {
                olapTable.readUnlock();
            }
        }
        throw new DdlException("failed to create auto partition " + initialName + " after retries");
    }

    private static Range<PartitionKey> getFixedRangeFromAddPartitionOp(PartitionInfo partitionInfo,
            AddPartitionOp addPartitionOp) {
        SinglePartitionDesc desc = addPartitionOp.getSingeRangePartitionDesc();
        PartitionKeyDesc keyDesc = desc.getPartitionKeyDesc();
        if (keyDesc == null || keyDesc.getPartitionType() != PartitionKeyDesc.PartitionKeyValueType.FIXED) {
            return null;
        }
        try {
            List<Column> partitionColumns = partitionInfo.getPartitionColumns();
            PartitionKey lower = PartitionKey.createPartitionKey(keyDesc.getLowerValues(), partitionColumns);
            PartitionKey upper = PartitionKey.createPartitionKey(keyDesc.getUpperValues(), partitionColumns);
            if (lower.compareTo(upper) >= 0) {
                return null;
            }
            return Range.closedOpen(lower, upper);
        } catch (AnalysisException | IllegalArgumentException e) {
            return null;
        }
    }

    private static String findRangePartitionName(OlapTable olapTable, PartitionInfo partitionInfo,
            Range<PartitionKey> desiredRange) {
        if (!(partitionInfo instanceof RangePartitionInfo)) {
            return null;
        }
        RangePartitionInfo rangePartitionInfo = (RangePartitionInfo) partitionInfo;
        for (Map.Entry<Long, PartitionItem> entry : rangePartitionInfo.getPartitionItemEntryList(false, false)) {
            PartitionItem item = entry.getValue();
            if (item instanceof RangePartitionItem
                    && desiredRange.equals(((RangePartitionItem) item).getItems())) {
                Partition partition = olapTable.getPartition(entry.getKey());
                if (partition != null) {
                    return partition.getName();
                }
            }
        }
        return null;
    }

    private static String allocateAutoPartitionName(OlapTable olapTable, String baseName) {
        for (int i = 1; i <= 1000; i++) {
            String candidate = baseName + "_" + i;
            if (!olapTable.checkPartitionNameExist(candidate)) {
                return candidate;
            }
        }
        return null;
    }

    private static void remapResolvedPartitionName(Map<String, String> generatedToResolved,
            String oldName, String newName) {
        for (Map.Entry<String, String> entry : generatedToResolved.entrySet()) {
            if (entry.getValue().equals(oldName)) {
                entry.setValue(newName);
            }
        }
    }

    private static List<PartitionResultSnapshot> snapshotPartitionResultsByName(OlapTable olapTable,
            Collection<String> partitionNames, boolean loadToSingleTablet, boolean enableAdaptiveRandomBucket,
            String resultName) throws UserException {
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        int partColNum = partitionInfo.getPartitionColumns().size();
        List<PartitionResultSnapshot> partitionSnapshots = new ArrayList<>();
        for (String partitionName : partitionNames) {
            Partition partition = olapTable.getPartition(partitionName);
            if (partition == null) {
                throw new UserException(String.format(
                        "partition %s was dropped concurrently while building %s result, please retry",
                        partitionName, resultName));
            }
            partitionSnapshots.add(snapshotPartitionResult(partitionInfo, partColNum, partition, partitionName,
                    loadToSingleTablet, enableAdaptiveRandomBucket, resultName));
        }
        return partitionSnapshots;
    }

    private static List<PartitionResultSnapshot> snapshotPartitionResultsById(OlapTable olapTable,
            Collection<Long> partitionIds, boolean loadToSingleTablet, boolean enableAdaptiveRandomBucket,
            String resultName) throws UserException {
        PartitionInfo partitionInfo = olapTable.getPartitionInfo();
        int partColNum = partitionInfo.getPartitionColumns().size();
        List<PartitionResultSnapshot> partitionSnapshots = new ArrayList<>();
        for (long partitionId : partitionIds) {
            Partition partition = olapTable.getPartition(partitionId);
            if (partition == null) {
                throw new UserException(String.format(
                        "partition %d was dropped concurrently while building %s result, please retry",
                        partitionId, resultName));
            }
            partitionSnapshots.add(snapshotPartitionResult(partitionInfo, partColNum, partition,
                    String.valueOf(partitionId), loadToSingleTablet, enableAdaptiveRandomBucket, resultName));
        }
        return partitionSnapshots;
    }

    private static PartitionResultSnapshot snapshotPartitionResult(PartitionInfo partitionInfo, int partColNum,
            Partition partition, String partitionLabel, boolean loadToSingleTablet,
            boolean enableAdaptiveRandomBucket, String resultName) throws UserException {
        long partitionId = partition.getId();
        PartitionItem partitionItem = partitionInfo.getItem(partitionId);
        // Unpartitioned temporary partitions have no partition item or boundary keys.
        if (partitionItem == null && partitionInfo.getType() != PartitionType.UNPARTITIONED) {
            throw new UserException(String.format(
                    "partition item of %s was dropped concurrently while building %s result, please retry",
                    partitionLabel, resultName));
        }

        TOlapTablePartition tPartition = new TOlapTablePartition();
        tPartition.setId(partitionId);
        OlapTableSink.setPartitionKeys(tPartition, partitionItem, partColNum);
        List<TabletLocationSnapshot> partitionTabletSnapshot = new ArrayList<>();
        for (MaterializedIndex index : partition.getMaterializedIndices(MaterializedIndex.IndexExtState.ALL, true)) {
            List<Tablet> indexTablets = new ArrayList<>(index.getTablets());
            if (index.isChangelog()) {
                for (Tablet tablet : indexTablets) {
                    long baseTabletId = tablet.getChangelogBaseTabletId();
                    Tablet baseTablet = partition.getBaseIndex().getTablet(baseTabletId);
                    Preconditions.checkNotNull(baseTablet,
                            "changelog tablet %s's base tablet %s can not be found in partition %s",
                            tablet.getId(), baseTabletId, partitionId);
                    partitionTabletSnapshot.add(new TabletLocationSnapshot(tablet, baseTablet));
                }
            } else {
                tPartition.addToIndexes(new TOlapTableIndexTablets(index.getId(), Lists.newArrayList(
                        indexTablets.stream().map(Tablet::getId).collect(Collectors.toList()))));
                tPartition.setNumBuckets(indexTablets.size());
                for (Tablet tablet : indexTablets) {
                    partitionTabletSnapshot.add(new TabletLocationSnapshot(tablet, null));
                }
            }
        }
        tPartition.setIsMutable(partitionInfo.getIsMutable(partitionId));
        boolean randomDistribution =
                partition.getDistributionInfo().getType() == DistributionInfo.DistributionInfoType.RANDOM;
        boolean cacheLoadTabletIdx = (loadToSingleTablet || enableAdaptiveRandomBucket) && randomDistribution;
        int quorum = partitionInfo.getReplicaAllocation(partitionId).getTotalReplicaNum() / 2 + 1;
        return new PartitionResultSnapshot(partition, partitionId, tPartition, partitionTabletSnapshot, quorum,
                cacheLoadTabletIdx);
    }

    public TGetMetaResult getMeta(TGetMetaRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get meta request: {}", request);
        }

        TGetMetaResult result = new TGetMetaResult();
        TStatus status = checkMaster();
        result.setStatus(status);

        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        try {
            result = getMetaImpl(request, clientAddr);
        } catch (UserException e) {
            LOG.warn("failed to get meta: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }
        return result;
    }

    private TGetMetaResult getMetaImpl(TGetMetaRequest request, String clientIp)
            throws Exception {
        // Step 1: check fields
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }
        if (!request.isSetDb()) {
            throw new UserException("db is not set");
        }

        // Step 2: check auth
        TGetMetaResult result = new TGetMetaResult();
        result.setStatus(new TStatus(TStatusCode.OK));
        Database db = null;
        List<Table> tables = null;

        if (Strings.isNullOrEmpty(request.getToken())) {
            TGetMetaDB getMetaDb = request.getDb();

            if (getMetaDb.isSetId()) {
                db = Env.getCurrentInternalCatalog().getDbNullable(getMetaDb.getId());
            } else if (getMetaDb.isSetName()) {
                db = Env.getCurrentInternalCatalog().getDbNullable(getMetaDb.getName());
            }

            if (db == null) {
                LOG.warn("db not found {}", getMetaDb);
                return result;
            }

            if (getMetaDb.isSetTables()) {
                tables = Lists.newArrayList();
                List<TGetMetaTable> getMetaTables = getMetaDb.getTables();
                for (TGetMetaTable getMetaTable : getMetaTables) {
                    Table table = null;
                    if (getMetaTable.isSetId()) {
                        table = db.getTableNullable(getMetaTable.getId());
                    } else {
                        table = db.getTableNullable(getMetaTable.getName());
                    }

                    if (table == null) {
                        // Since Database.getTableNullable is lock-free, we need to take lock and check again,
                        // to ensure the visibility of the table.
                        db.readLock();
                        try {
                            if (getMetaTable.isSetId()) {
                                table = db.getTableNullable(getMetaTable.getId());
                            } else {
                                table = db.getTableNullable(getMetaTable.getName());
                            }
                        } finally {
                            db.readUnlock();
                        }
                    }

                    if (table == null) {
                        LOG.warn("table not found {}", getMetaTable);
                        continue;
                    }

                    tables.add(table);
                }
            }

            if (tables == null) {
                checkDbPasswordAndPrivs(request.getUser(), request.getPasswd(), db.getFullName(), clientIp,
                        PrivPredicate.SELECT);
            } else {
                List<String> tableList = Lists.newArrayList();
                for (Table table : tables) {
                    tableList.add(table.getName());
                }
                checkPasswordAndPrivs(request.getUser(), request.getPasswd(), db.getFullName(), tableList,
                        clientIp,
                        PrivPredicate.SELECT);
            }
        }

        // Step 3: get meta
        try {
            return Env.getMeta(db, tables);
        } catch (Throwable e) {
            throw e;
        }
    }

    @Override
    public TGetColumnInfoResult getColumnInfo(TGetColumnInfoRequest request) {
        TGetColumnInfoResult result = new TGetColumnInfoResult();
        TStatus status = checkMaster();
        result.setStatus(status);
        long dbId = request.getDbId();
        long tableId = request.getTableId();
        if (status.getStatusCode() != TStatusCode.OK) {
            return result;
        }

        Database db = Env.getCurrentInternalCatalog().getDbNullable(dbId);
        if (db == null) {
            status.setStatusCode(TStatusCode.NOT_FOUND);
            status.setErrorMsgs(Lists.newArrayList(String.format("dbId=%d is not exists", dbId)));
            return result;
        }
        Table table = db.getTableNullable(tableId);
        if (table == null) {
            status.setStatusCode(TStatusCode.NOT_FOUND);
            status.setErrorMsgs(
                    (Lists.newArrayList(String.format("dbId=%d tableId=%d is not exists", dbId, tableId))));
            return result;
        }
        List<TColumnInfo> columnsResult = Lists.newArrayList();
        for (Column column : table.getBaseSchema(true)) {
            final TColumnInfo info = new TColumnInfo();
            info.setColumnName(column.getName());
            info.setColumnId(column.getUniqueId());
            columnsResult.add(info);
        }
        result.setColumns(columnsResult);
        return result;
    }

    public TGetBackendMetaResult getBackendMeta(TGetBackendMetaRequest request) {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive get backend meta request: {}", request);
        }

        TGetBackendMetaResult result = new TGetBackendMetaResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);

        try {
            result = getBackendMetaImpl(request, clientAddr);
        } catch (UserException e) {
            LOG.warn("failed to get backend meta: {}", e.getMessage());
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(e.getMessage());
        } catch (Throwable e) {
            LOG.warn("catch unknown result.", e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
        }

        return result;
    }

    private TGetBackendMetaResult getBackendMetaImpl(TGetBackendMetaRequest request, String clientAddr)
            throws UserException {
        // Step 1: Check fields
        if (!request.isSetUser()) {
            throw new UserException("user is not set");
        }
        if (!request.isSetPasswd()) {
            throw new UserException("passwd is not set");
        }

        // Step 2: check auth
        checkPassword(request.getUser(), request.getPasswd(), clientAddr);

        // TODO: check getBackendMeta privilege, which privilege should be checked?

        // Step 3: get meta
        try {
            TGetBackendMetaResult result = new TGetBackendMetaResult();
            result.setStatus(new TStatus(TStatusCode.OK));

            final SystemInfoService systemInfoService = Env.getCurrentSystemInfo();
            List<Backend> backends = systemInfoService.getAllBackendsByAllCluster().values().asList();

            for (Backend backend : backends) {
                TBackend tBackend = new TBackend();
                tBackend.setId(backend.getId());
                tBackend.setHost(backend.getHost());
                tBackend.setHttpPort(backend.getHttpPort());
                tBackend.setBrpcPort(backend.getBrpcPort());
                tBackend.setBePort(backend.getBePort());
                tBackend.setIsAlive(backend.isAlive());
                result.addToBackends(tBackend);
            }

            return result;
        } catch (Throwable e) {
            throw e;
        }
    }

    class TableStats {
        public long updatedRowCount;
    }

    public TStatus reportCommitTxnResult(TReportCommitTxnResultRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        // FE only has one master, this should not be a problem
        if (!Env.getCurrentEnv().isMaster()) {
            LOG.error("failed to handle load stats report: not master, backend:{}",
                    clientAddr);
            return new TStatus(TStatusCode.NOT_MASTER);
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("receive load stats report from backend: {}, dbId: {}, txnId: {}, label: {}, tabletIds: {}",
                    clientAddr, request.getDbId(), request.getTxnId(), request.getLabel(), request.getTabletIds());
        }

        try {
            List<Long> tabletIds = request.isSetTabletIds() ? request.getTabletIds() : Collections.emptyList();
            if (LOG.isDebugEnabled()) {
                LOG.debug("force sync tablet stats for txnId: {}, tabletNum: {}, tabletIds: {}", request.txnId,
                        tabletIds.size(), tabletIds);
            }
            if (request.isSetTxnId() && request.getTxnId() != -1) {
                byte[] receivedProtobufBytes = request.getPayload();
                if (receivedProtobufBytes == null || receivedProtobufBytes.length <= 0) {
                    return new TStatus(TStatusCode.INVALID_ARGUMENT);
                }
                CommitTxnResponse commitTxnResponse = CommitTxnResponse.parseFrom(receivedProtobufBytes);
                Env.getCurrentGlobalTransactionMgr().afterCommitTxnResp(commitTxnResponse, null, tabletIds);
            } else {
                // compaction notify update tablet stats
                CloudTabletStatMgr.getInstance().addActiveTablets(tabletIds);
            }
        } catch (InvalidProtocolBufferException e) {
            // Handle the exception, log it, or take appropriate action
            e.printStackTrace();
        }

        return new TStatus(TStatusCode.OK);
    }

    @Override
    public TShowProcessListResult showProcessList(TShowProcessListRequest request) throws TException {
        if (!request.isSetCurrentUserIdent()) {
            throw new TException("Current user identity is not set");
        }
        boolean isShowFullSql = false;
        if (request.isSetShowFullSql()) {
            isShowFullSql = request.isShowFullSql();
        }
        UserIdentity userIdentity = UserIdentity.fromThrift(request.getCurrentUserIdent());
        String timeZone = VariableMgr.getDefaultSessionVariable().getTimeZone();
        if (request.isSetTimeZone()) {
            timeZone = request.getTimeZone();
        }
        List<List<String>> processList = ExecuteEnv.getInstance().getScheduler()
                .listConnectionForRpc(userIdentity, isShowFullSql, Optional.of(timeZone));
        TShowProcessListResult result = new TShowProcessListResult();
        result.setProcessList(processList);
        return result;
    }

    @Override
    public TShowUserResult showUser(TShowUserRequest request) {
        UserIdentity currentUser = null;
        if (request.isSetCurrentUserIdent()) {
            currentUser = UserIdentity.fromThrift(request.current_user_ident);
        }
        List<List<String>> userInfo = Env.getCurrentEnv().getAuth().getAllUserInfo(currentUser);
        TShowUserResult result = new TShowUserResult();
        result.setUserinfoList(userInfo);
        return result;
    }

    public TStatus syncQueryColumns(TSyncQueryColumns request) throws TException {
        Env.getCurrentEnv().getAnalysisManager().mergeFollowerQueryColumns(request.highPriorityColumns,
                request.midPriorityColumns);
        return new TStatus(TStatusCode.OK);
    }

    @Override
    public TFetchRunningQueriesResult fetchRunningQueries(TFetchRunningQueriesRequest request) {
        TFetchRunningQueriesResult result = new TFetchRunningQueriesResult();
        if (!Env.getCurrentEnv().isReady()) {
            result.setStatus(new TStatus(TStatusCode.ILLEGAL_STATE));
            return result;
        }

        List<TUniqueId> runningQueries = Lists.newArrayList();
        List<Coordinator> allCoordinators = QeProcessorImpl.INSTANCE.getAllCoordinators();

        for (Coordinator coordinator : allCoordinators) {
            runningQueries.add(coordinator.getQueryId());
        }

        result.setStatus(new TStatus(TStatusCode.OK));
        result.setRunningQueries(runningQueries);
        return result;
    }

    @Override
    public TFetchRoutineLoadJobResult fetchRoutineLoadJob(TFetchRoutineLoadJobRequest request) {
        TFetchRoutineLoadJobResult result = new TFetchRoutineLoadJobResult();

        if (!Env.getCurrentEnv().isReady()) {
            return result;
        }

        RoutineLoadManager routineLoadManager = Env.getCurrentEnv().getRoutineLoadManager();
        List<TRoutineLoadJob> jobInfos = Lists.newArrayList();
        List<RoutineLoadJob> routineLoadJobs = routineLoadManager.getAllRoutineLoadJobs();
        for (RoutineLoadJob job : routineLoadJobs) {
            TRoutineLoadJob jobInfo = new TRoutineLoadJob();
            jobInfo.setJobId(String.valueOf(job.getId()));
            jobInfo.setJobName(job.getName());
            jobInfo.setCreateTime(job.getCreateTimestampString());
            jobInfo.setPauseTime(job.getPauseTimestampString());
            jobInfo.setEndTime(job.getEndTimestampString());
            String dbName = "";
            String tableName = "";
            try {
                dbName = job.getDbFullName();
                tableName = job.getTableName();
            } catch (MetaNotFoundException e) {
                LOG.warn("Failed to get db or table name for routine load job: {}", job.getId(), e);
            }
            jobInfo.setDbName(dbName);
            jobInfo.setTableName(tableName);
            jobInfo.setState(job.getState().name());
            jobInfo.setCurrentTaskNum(String.valueOf(job.getSizeOfRoutineLoadTaskInfoList()));
            jobInfo.setJobProperties(job.jobPropertiesToJsonString());
            jobInfo.setDataSourceProperties(job.dataSourcePropertiesJsonToString());
            jobInfo.setCustomProperties(job.customPropertiesJsonToString());
            jobInfo.setStatistic(job.getStatistic());
            jobInfo.setProgress(job.getProgress().toJsonString());
            jobInfo.setLag(job.getLag());
            jobInfo.setReasonOfStateChanged(job.getStateReason());
            jobInfo.setErrorLogUrls(Joiner.on(", ").join(job.getErrorLogUrls()));
            jobInfo.setFirstErrorMsg(job.getFirstErrorMsg());
            jobInfo.setUserName(job.getUserIdentity().getQualifiedUser());
            jobInfo.setCurrentAbortTaskNum(job.getJobStatistic().currentAbortedTaskNum);
            jobInfo.setIsAbnormalPause(job.isAbnormalPause());
            jobInfo.setComputeGroup(job.getClusterInfo());
            jobInfos.add(jobInfo);
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("routine load job infos: {}", jobInfos);
        }
        result.setRoutineLoadJobs(jobInfos);

        return result;
    }

    @Override
    public TFetchLoadJobResult fetchLoadJob(TFetchLoadJobRequest request) {
        TFetchLoadJobResult result = new TFetchLoadJobResult();

        if (!Env.getCurrentEnv().isReady()) {
            return result;
        }

        // Create a ConnectContext with skipAuth=true for system table access
        // This is necessary because LoadJob.checkAuth() requires a ConnectContext
        // and system table queries from backend don't have user context
        ConnectContext ctx = new ConnectContext();
        ctx.setEnv(Env.getCurrentEnv());
        ctx.setSkipAuth(true);
        ctx.setThreadLocalInfo();

        try {
            LoadManager loadManager = Env.getCurrentEnv().getLoadManager();
            List<TLoadJob> jobInfos = Lists.newArrayList();
            List<String> dbNames = Env.getCurrentInternalCatalog().getDbNames();
            for (String dbName : dbNames) {
                DatabaseIf db;
                try {
                    db = Env.getCurrentInternalCatalog().getDbOrAnalysisException(dbName);
                } catch (Exception e) {
                    LOG.warn("Failed to get database: {}", dbName, e);
                    continue;
                }
                long dbId = db.getId();
                try {
                    List<List<Comparable>> loadJobInfosByDb = loadManager.getLoadJobInfosByDb(
                            dbId, null, false, null);
                    for (List<Comparable> jobInfo : loadJobInfosByDb) {
                        TLoadJob tJob = new TLoadJob();
                        // Based on LOAD_TITLE_NAMES order:
                        // JobId, Label, State, Progress, Type, EtlInfo, TaskInfo, ErrorMsg, CreateTime,
                        // EtlStartTime, EtlFinishTime, LoadStartTime, LoadFinishTime, URL, JobDetails,
                        // TransactionId, ErrorTablets, User, Comment, FirstErrorMsg
                        if (jobInfo.size() >= 20) {
                            tJob.setJobId(String.valueOf(jobInfo.get(0)));
                            tJob.setLabel(String.valueOf(jobInfo.get(1)));
                            tJob.setState(String.valueOf(jobInfo.get(2)));
                            tJob.setProgress(String.valueOf(jobInfo.get(3)));
                            tJob.setType(String.valueOf(jobInfo.get(4)));
                            tJob.setEtlInfo(String.valueOf(jobInfo.get(5)));
                            tJob.setTaskInfo(String.valueOf(jobInfo.get(6)));
                            tJob.setErrorMsg(String.valueOf(jobInfo.get(7)));
                            tJob.setCreateTime(String.valueOf(jobInfo.get(8)));
                            tJob.setEtlStartTime(String.valueOf(jobInfo.get(9)));
                            tJob.setEtlFinishTime(String.valueOf(jobInfo.get(10)));
                            tJob.setLoadStartTime(String.valueOf(jobInfo.get(11)));
                            tJob.setLoadFinishTime(String.valueOf(jobInfo.get(12)));
                            tJob.setUrl(String.valueOf(jobInfo.get(13)));
                            tJob.setJobDetails(String.valueOf(jobInfo.get(14)));
                            tJob.setTransactionId(String.valueOf(jobInfo.get(15)));
                            tJob.setErrorTablets(String.valueOf(jobInfo.get(16)));
                            tJob.setUser(String.valueOf(jobInfo.get(17)));
                            tJob.setComment(String.valueOf(jobInfo.get(18)));
                            tJob.setFirstErrorMsg(String.valueOf(jobInfo.get(19)));
                            jobInfos.add(tJob);
                        }
                    }
                } catch (Exception e) {
                    LOG.warn("Failed to get load jobs for database: {}", dbName, e);
                }
            }
            if (LOG.isDebugEnabled()) {
                LOG.debug("load job infos: {}", jobInfos);
            }
            result.setLoadJobs(jobInfos);

            return result;
        } finally {
            ConnectContext.remove();
        }
    }

    @Override
    public TGetTableTDEInfoResult getTableTDEInfo(TGetTableTDEInfoRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive getTableTDEInfo request: {}, backend: {}", request, clientAddr);
        }

        if (!request.isSetDbId()) {
            TStatus status = new TStatus()
                    .setStatusCode(TStatusCode.INVALID_ARGUMENT);
            status.addToErrorMsgs("Missing db id field");
            return new TGetTableTDEInfoResult().setStatus(status);
        }
        if (!request.isSetTableId()) {
            TStatus status = new TStatus()
                    .setStatusCode(TStatusCode.INVALID_ARGUMENT);
            status.addToErrorMsgs("Missing db id field");
            return new TGetTableTDEInfoResult().setStatus(status);
        }
        Optional<Database> db = Env.getCurrentEnv().getInternalCatalog().getDb(request.getDbId());
        if (!db.isPresent()) {
            TStatus status = new TStatus()
                    .setStatusCode(TStatusCode.NOT_FOUND);
            status.addToErrorMsgs("Db=" + request.getDbId() + " not found");
            return new TGetTableTDEInfoResult().setStatus(status);
        }
        Optional<Table> tbl = db.get().getTable(request.getTableId());
        if (!tbl.isPresent()) {
            TStatus status = new TStatus()
                    .setStatusCode(TStatusCode.NOT_FOUND);
            status.addToErrorMsgs("Table=" + request.getTableId() + " not found");
            return new TGetTableTDEInfoResult().setStatus(status);
        }

        TEncryptionAlgorithm tdeAlgorithm = ((OlapTable) tbl.get()).getTableProperty().getTDEAlgorithm();
        TStatus status = new TStatus();
        status.setStatusCode(TStatusCode.OK);
        TGetTableTDEInfoResult result = new TGetTableTDEInfoResult();
        result.setAlgorithm(tdeAlgorithm).setStatus(status);
        return result;
    }

    /**
     * only copy basic meta about table
     * do not copy the partitions
     * @param request
     * @return
     * @throws TException
     */
    @Override
    public TGetOlapTableMetaResult getOlapTableMeta(TGetOlapTableMetaRequest request) throws TException {
        String clientAddr = getClientAddrAsString();
        if (LOG.isDebugEnabled()) {
            LOG.debug("receive getOlapTableMeta request: {}, client: {}", request, clientAddr);
        }
        TGetOlapTableMetaResult result = new TGetOlapTableMetaResult();
        TStatus status = new TStatus(TStatusCode.OK);
        result.setStatus(status);
        try {
            checkSingleTablePasswordAndPrivs(request.getUser(), request.getPasswd(), request.getDb(),
                    request.getTable(), clientAddr, PrivPredicate.SELECT);
            String dbName = request.getDb();
            Database db = Env.getCurrentInternalCatalog().getDbNullable(dbName);
            if (db == null) {
                throw new UserException("unknown database, database=" + dbName);
            }
            OlapTable table = (OlapTable) db.getTableNullable(request.getTable());
            if (table == null) {
                throw new UserException("unknown table, table=" + request.getTable());
            }
            MetaContext metaContext = new MetaContext();
            metaContext.setMetaVersion(FeConstants.meta_version);
            metaContext.setThreadLocalInfo();
            try (ByteArrayOutputStream bOutputStream = new ByteArrayOutputStream(8192)) {
                Set<Long> updatedPartitionIds;
                Set<Long> updatedTempPartitionIds;
                Map<Long, String> partitionChecksums = Maps.newHashMap();
                Map<Long, String> tempPartitionChecksums = Maps.newHashMap();
                table.readLock();
                try {
                    OlapTable copyTable = table.copyTableMeta();
                    try (DataOutputStream out = new DataOutputStream(bOutputStream)) {
                        copyTable.write(out);
                        out.flush();
                        result.setTableMeta(bOutputStream.toByteArray());
                    }
                    updatedPartitionIds = Sets.newHashSet(table.getPartitionIds());
                    collectPartitionChanges(table, request.getTableId(), request.getPartitions(), false,
                            updatedPartitionIds, partitionChecksums, result);
                    updatedTempPartitionIds = Sets.newHashSet(table.getTempPartitions().getPartitionIds());
                    collectPartitionChanges(table, request.getTableId(), request.getTempPartitions(), true,
                            updatedTempPartitionIds, tempPartitionChecksums, result);
                    if (LOG.isDebugEnabled()) {
                        LOG.debug("receive getOlapTableMeta db: {} table:{} update partitions: {} "
                                        + "removed partition:{} update temp partitions: {} removed temp partition:{}",
                                request.getDb(), request.getTable(), updatedPartitionIds.size(),
                                result.getRemovedPartitionsSize(), updatedTempPartitionIds.size(),
                                result.getRemovedTempPartitionsSize());
                    }
                    addUpdatedPartitions(table, updatedPartitionIds, false, partitionChecksums, bOutputStream, result);
                    addUpdatedPartitions(table, updatedTempPartitionIds, true, tempPartitionChecksums,
                            bOutputStream, result);
                } finally {
                    table.readUnlock();
                }
                return result;
            } finally {
                MetaContext.remove();
            }
        } catch (AuthenticationException e) {
            LOG.warn("failed to check user auth: {}", e);
            status.setStatusCode(TStatusCode.NOT_AUTHORIZED);
            status.addToErrorMsgs(e.getMessage());
            return result;
        } catch (UserException e) {
            LOG.warn("failed to get table meta db:{} table:{} : {}",
                    request.getDb(), request.getTable(), e);
            status.setStatusCode(TStatusCode.ANALYSIS_ERROR);
            status.addToErrorMsgs(Strings.nullToEmpty(e.getMessage()));
            return result;
        } catch (Exception e) {
            LOG.warn("unknown exception when get table meta db:{} table:{} : {}",
                    request.getDb(), request.getTable(), e);
            status.setStatusCode(TStatusCode.INTERNAL_ERROR);
            status.addToErrorMsgs(e.getMessage());
            return result;
        }
    }

    private void collectPartitionChanges(OlapTable table, long requestTableId,
            List<TPartitionMeta> partitionMetas, boolean tempPartition, Set<Long> updatedPartitionIds,
            Map<Long, String> partitionChecksums, TGetOlapTableMetaResult result) {
        if (partitionMetas == null) {
            return;
        }
        for (TPartitionMeta partitionMeta : partitionMetas) {
            long partitionId = partitionMeta.getId();
            if (requestTableId != table.getId()) {
                addRemovedPartition(result, partitionId, tempPartition);
                continue;
            }
            Partition partition = getPartition(table, partitionId, tempPartition);
            if (partition == null) {
                addRemovedPartition(result, partitionId, tempPartition);
                continue;
            }
            if (isPartitionVersionMatched(partition, partitionMeta)) {
                if (!partitionMeta.isSetMetaChecksum()) {
                    updatedPartitionIds.remove(partitionId);
                    continue;
                }
                String metaChecksum = getPartitionMetaChecksum(partition, partitionChecksums);
                if (metaChecksum.equals(partitionMeta.getMetaChecksum())) {
                    updatedPartitionIds.remove(partitionId);
                }
            }
        }
    }

    private void addUpdatedPartitions(OlapTable table, Set<Long> updatedPartitionIds, boolean tempPartition,
            Map<Long, String> partitionChecksums, ByteArrayOutputStream bOutputStream,
            TGetOlapTableMetaResult result) throws IOException {
        for (Long partitionId : updatedPartitionIds) {
            Partition partition = getPartition(table, partitionId, tempPartition);
            Preconditions.checkState(partition != null);
            String metaChecksum = getPartitionMetaChecksum(partition, partitionChecksums);
            bOutputStream.reset();
            try (DataOutputStream out = new DataOutputStream(bOutputStream)) {
                Text.writeString(out, GsonUtils.GSON.toJson(partition));
                out.flush();
                if (tempPartition) {
                    result.addToUpdatedTempPartitions(ByteBuffer.wrap(bOutputStream.toByteArray()));
                    result.addToUpdatedTempPartitionChecksums(metaChecksum);
                } else {
                    result.addToUpdatedPartitions(ByteBuffer.wrap(bOutputStream.toByteArray()));
                    result.addToUpdatedPartitionChecksums(metaChecksum);
                }
            }
        }
    }

    private String getPartitionMetaChecksum(Partition partition, Map<Long, String> partitionChecksums) {
        return partitionChecksums.computeIfAbsent(partition.getId(), key -> partition.getMetaChecksum());
    }

    private Partition getPartition(OlapTable table, long partitionId, boolean tempPartition) {
        return tempPartition ? table.getTempPartitions().getPartition(partitionId) : table.getPartition(partitionId);
    }

    private void addRemovedPartition(TGetOlapTableMetaResult result, long partitionId, boolean tempPartition) {
        if (tempPartition) {
            result.addToRemovedTempPartitions(partitionId);
        } else {
            result.addToRemovedPartitions(partitionId);
        }
    }

    private boolean isPartitionVersionMatched(Partition partition, TPartitionMeta partitionMeta) {
        return partition.getVisibleVersion() == partitionMeta.getVisibleVersion()
                && partition.getVisibleVersionTime() == partitionMeta.getVisibleVersionTime();
    }

    @Override
    public TStatus syncCloudTabletStats(TSyncCloudTabletStatsRequest request)
            throws TException {
        TStatus status = new TStatus(TStatusCode.OK);
        if (Env.getCurrentEnv().isMaster()) {
            LOG.warn("syncCloudTabletStats called on master, ignoring");
            return status;
        }

        byte[] receivedProtobufBytes = request.getTabletStatsPb();
        if (receivedProtobufBytes == null || receivedProtobufBytes.length <= 0) {
            status.setStatusCode(TStatusCode.INVALID_ARGUMENT);
            status.addToErrorMsgs("TabletStatsPb is null or empty");
            return status;
        }
        GetTabletStatsResponse getTabletStatsResponse;
        try {
            getTabletStatsResponse = GetTabletStatsResponse.parseFrom(receivedProtobufBytes);
        } catch (Exception e) {
            status.setStatusCode(TStatusCode.INVALID_ARGUMENT);
            status.addToErrorMsgs("parse GetTabletStatsResponse error: " + e.getMessage());
            return status;
        }
        CloudTabletStatMgr.getInstance().syncTabletStats(getTabletStatsResponse);
        return status;
    }

    private TStatus checkMaster() {
        TStatus status = new TStatus(TStatusCode.OK);
        if (!Env.getCurrentEnv().isMaster()) {
            status.setStatusCode(TStatusCode.NOT_MASTER);
            status.addToErrorMsgs(NOT_MASTER_ERR_MSG);
        }
        return status;
    }

    private static final class AdaptiveBucketSinkContext {
        private final boolean enableAdaptiveRandomBucket;
        private final List<Long> sinkBackendIds;
        private final int sinkInstanceNum;

        private AdaptiveBucketSinkContext(boolean enableAdaptiveRandomBucket, List<Long> sinkBackendIds,
                int sinkInstanceNum) {
            this.enableAdaptiveRandomBucket = enableAdaptiveRandomBucket;
            this.sinkBackendIds = sinkBackendIds;
            this.sinkInstanceNum = sinkInstanceNum;
        }
    }

    private static AdaptiveBucketSinkContext disabledAdaptiveBucketSinkContext() {
        return new AdaptiveBucketSinkContext(false, Lists.newArrayList(), 1);
    }

    private static AdaptiveBucketSinkContext collectAdaptiveBucketSinkContext(TUniqueId queryId, long tableId) {
        if (queryId == null) {
            return disabledAdaptiveBucketSinkContext();
        }
        Coordinator coordinator = QeProcessorImpl.INSTANCE.getCoordinator(queryId);
        if (coordinator == null) {
            return disabledAdaptiveBucketSinkContext();
        }
        Set<Long> sinkBackendIds = new TreeSet<>();
        int sinkInstanceNum = 0;
        for (PipelineDistributedPlan distributedPlan :
                coordinator.getCoordinatorContext().distributedPlans) {
            if (!(distributedPlan.getFragmentJob().getFragment().getSink() instanceof OlapTableSink)) {
                continue;
            }
            OlapTableSink sink = (OlapTableSink) distributedPlan.getFragmentJob().getFragment().getSink();
            if (sink.getDstTable().getId() != tableId) {
                continue;
            }
            if (!sink.shouldAssignAdaptiveRandomBucket()) {
                continue;
            }
            sinkInstanceNum += distributedPlan.getInstanceJobs().size();
            for (AssignedJob assignedJob : distributedPlan.getInstanceJobs()) {
                sinkBackendIds.add(assignedJob.getAssignedWorker().id());
            }
        }
        if (sinkBackendIds.isEmpty()) {
            return disabledAdaptiveBucketSinkContext();
        }
        return new AdaptiveBucketSinkContext(true, new ArrayList<>(sinkBackendIds), Math.max(sinkInstanceNum, 1));
    }

    private static void assignAdaptiveBucketToPartition(TOlapTablePartition partition,
            List<TTabletLocation> partitionTablets, long currentBeId, long tableId, TUniqueId queryId,
            boolean enableAdaptiveRandomBucket) {
        if (!enableAdaptiveRandomBucket || !partition.isSetLoadTabletIdx() || currentBeId <= 0) {
            return;
        }
        AdaptiveBucketSinkContext sinkContext = collectAdaptiveBucketSinkContext(queryId, tableId);
        if (!sinkContext.enableAdaptiveRandomBucket) {
            sinkContext = new AdaptiveBucketSinkContext(true, Lists.newArrayList(currentBeId), 1);
            LOG.warn("Adaptive random bucket sink context not found for runtime partition {}, "
                            + "fallback to currentBeId={}, tableId={}, queryId={}",
                    partition.getId(), currentBeId, tableId, queryId);
        }
        if (LOG.isDebugEnabled()) {
            LOG.debug("Adaptive random bucket replanning partition={}, currentBeId={}, tableId={}, queryId={}, "
                            + "sinkBackendIds={}, sinkInstanceNum={}",
                    partition.getId(), currentBeId, tableId, queryId, sinkContext.sinkBackendIds,
                    sinkContext.sinkInstanceNum);
        }
        Map<Long, Map<Long, OlapTableSink.AdaptiveBucketAssignment>> assignments =
                OlapTableSink.computeAdaptiveRandomBucketAssignments(
                        sinkContext.sinkBackendIds, Lists.newArrayList(partition), partitionTablets,
                        sinkContext.sinkInstanceNum);
        Map<Long, OlapTableSink.AdaptiveBucketAssignment> partitionAssignments = assignments.get(currentBeId);
        if (partitionAssignments == null || !partitionAssignments.containsKey(partition.getId())) {
            LOG.warn("Adaptive random bucket found no partition assignment for partition {}, currentBeId={}, "
                            + "tableId={}, queryId={}, sinkBackendIds={}, fallback to current BE only",
                    partition.getId(), currentBeId, tableId, queryId, sinkContext.sinkBackendIds);
            assignments = OlapTableSink.computeAdaptiveRandomBucketAssignments(
                    Lists.newArrayList(currentBeId), Lists.newArrayList(partition), partitionTablets, 1);
            partitionAssignments = assignments.get(currentBeId);
        }
        if (partitionAssignments != null && partitionAssignments.containsKey(partition.getId())) {
            OlapTableSink.AdaptiveBucketAssignment assignment = partitionAssignments.get(partition.getId());
            if (LOG.isDebugEnabled()) {
                LOG.debug("Adaptive random bucket replan result partition={}, currentBeId={}, tableId={}, "
                                + "bucketBeId={}, loadTabletIdx={}, localBucketSeqs={}",
                        partition.getId(), currentBeId, tableId, assignment.getBucketBeId(),
                        assignment.getLoadTabletIdx(), assignment.getLocalBucketSeqs());
            }
            OlapTableSink.applyAdaptiveRandomBucketAssignments(
                    Lists.newArrayList(partition), partitionAssignments);
        } else {
            LOG.warn("Adaptive random bucket fallback still found no partition assignment for partition {}, "
                            + "currentBeId={}, tableId={}, queryId={}",
                    partition.getId(), currentBeId, tableId, queryId);
        }
    }

    /**
     * Resolves a BE endpoint string ("host:heartbeat_port") to a Backend object.
     * Returns null if the endpoint is malformed or the backend cannot be found.
     */
    private static Backend resolveBeEndpoint(String beEndpoint) {
        int colonIdx = beEndpoint.lastIndexOf(':');
        if (colonIdx < 0) {
            return null;
        }
        String host = beEndpoint.substring(0, colonIdx);
        try {
            int port = Integer.parseInt(beEndpoint.substring(colonIdx + 1));
            return Env.getCurrentSystemInfo().getBackendWithHeartbeatPort(host, port);
        } catch (NumberFormatException e) {
            return null;
        }
    }

}
