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

package org.apache.doris.qe.runtime;

import org.apache.doris.common.Pair;
import org.apache.doris.common.profile.ExecutionProfile;
import org.apache.doris.common.profile.SummaryProfile;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.scan.FileScanEncryptionGuard;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.DistributedPlanWorker;
import org.apache.doris.qe.CoordinatorContext;
import org.apache.doris.qe.protocol.TFastSerializer;
import org.apache.doris.rpc.BackendServiceClient;
import org.apache.doris.rpc.NativeFileEncryptionSupport;
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TPipelineInstanceParams;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.Maps;
import com.google.protobuf.ByteString;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TCompactProtocol;
import org.apache.thrift.protocol.TField;
import org.apache.thrift.protocol.TProtocolFactory;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.transport.TTransport;

import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

public class PipelineExecutionTaskBuilder {
    private CoordinatorContext coordinatorContext;

    public PipelineExecutionTaskBuilder(CoordinatorContext coordinatorContext) {
        this.coordinatorContext = coordinatorContext;
    }

    public static PipelineExecutionTask build(CoordinatorContext coordinatorContext,
            Map<DistributedPlanWorker, TPipelineFragmentParamsList> workerToFragmentsParam) {
        PipelineExecutionTaskBuilder builder = new PipelineExecutionTaskBuilder(coordinatorContext);
        return builder.buildTask(coordinatorContext, workerToFragmentsParam);
    }

    private PipelineExecutionTask buildTask(CoordinatorContext coordinatorContext,
            Map<DistributedPlanWorker, TPipelineFragmentParamsList> workerToFragmentsParam) {
        // Validate the complete worker graph before creating tasks: a remote BE also initiates exchanges
        // and reports back to the coordinator, independently of the FE-to-BE channel selected below.
        if (workerToFragmentsParam.keySet().stream().anyMatch(worker -> !isInternalWorker(worker))
                && !BackendServiceClient.supportsRemoteWorkers()) {
            throw new IllegalStateException("Private RPC TLS requires local query workers; set "
                    + "use_arrow_flight=true on the remote Doris catalog to read its results into local workers");
        }
        PipelineExecutionTask pipelineExecutionTask = new PipelineExecutionTask(
                coordinatorContext,
                buildMultiFragmentTasks(coordinatorContext, workerToFragmentsParam)
        );
        coordinatorContext.getJobProcessor().setPipelineExecutionTask(pipelineExecutionTask);
        return pipelineExecutionTask;
    }

    private Map<BackendWorker, MultiFragmentsPipelineTask> buildMultiFragmentTasks(
            CoordinatorContext coordinatorContext,
            Map<DistributedPlanWorker, TPipelineFragmentParamsList> workerToFragmentsParam) {

        Map<DistributedPlanWorker, SerializedFragments> workerToSerializeFragments =
                serializeFragments(workerToFragmentsParam);

        Map<BackendWorker, MultiFragmentsPipelineTask> fragmentTasks = Maps.newLinkedHashMap();
        for (Entry<DistributedPlanWorker, TPipelineFragmentParamsList> kv :
                workerToFragmentsParam.entrySet()) {
            BackendWorker worker = (BackendWorker) kv.getKey();
            TPipelineFragmentParamsList fragmentParamsList = kv.getValue();
            SerializedFragments serialized = workerToSerializeFragments.get(worker);

            Backend backend = worker.getBackend();
            fragmentTasks.put(
                    worker,
                    new MultiFragmentsPipelineTask(
                            coordinatorContext,
                            backend,
                            coordinatorContext.getBackendRpcTarget(worker),
                            serialized.bytes(),
                            buildSingleFragmentPipelineTask(
                                    coordinatorContext.executionProfile, backend, fragmentParamsList),
                            serialized.needsCapability()
                    )
            );
        }
        return fragmentTasks;
    }

    static Map<Integer, SingleFragmentPipelineTask> buildSingleFragmentPipelineTask(
            ExecutionProfile executionProfile, Backend backend, TPipelineFragmentParamsList fragmentParamsList) {
        Map<Integer, SingleFragmentPipelineTask> tasks = Maps.newLinkedHashMap();
        for (TPipelineFragmentParams fragmentParams : fragmentParamsList.getParamsList()) {
            int fragmentId = fragmentParams.getFragmentId();
            Set<TUniqueId> instanceIds = fragmentParams.getLocalParams()
                    .stream()
                    .map(TPipelineInstanceParams::getFragmentInstanceId)
                    .collect(Collectors.toSet());
            tasks.put(fragmentId, new SingleFragmentPipelineTask(backend, fragmentId, instanceIds));
            executionProfile.addFragmentBackend(fragmentId, backend.getId());
        }
        return tasks;
    }

    static boolean isInternalWorker(DistributedPlanWorker worker) {
        // Catalog identity survives distribution even when local and remote backend IDs/addresses coincide.
        return worker.getCatalogId() == InternalCatalog.INTERNAL_CATALOG_ID;
    }

    private Map<DistributedPlanWorker, SerializedFragments> serializeFragments(
            Map<DistributedPlanWorker, TPipelineFragmentParamsList> workerToFragmentsParam) {

        AtomicLong compressedSize = new AtomicLong(0);
        Map<DistributedPlanWorker, SerializedFragments> serializedFragments = workerToFragmentsParam.entrySet()
                .parallelStream()
                .map(kv -> {
                    try {
                        boolean needsCapability = FileScanEncryptionGuard.checkFragments(kv.getValue(),
                                () -> NativeFileEncryptionSupport.supported(((BackendWorker) kv.getKey()).getBackend()),
                                isInternalWorker(kv.getKey()));
                        ByteString serializeString =
                                new TFastSerializer(1024, fragmentProtocol((BackendWorker) kv.getKey()),
                                        needsCapability ? 64 << 20 : Integer.MAX_VALUE).serialize(kv.getValue());
                        return Pair.of(kv.getKey(), new SerializedFragments(serializeString, needsCapability));
                    } catch (Throwable t) {
                        throw new IllegalStateException(t.getMessage(), t);
                    }
                })
                .peek(kv -> compressedSize.addAndGet(kv.second.bytes().size()))
                .collect(Collectors.toMap(Pair::key, Pair::value));

        coordinatorContext.updateProfileIfPresent(
                profile -> profile.updateFragmentCompressedSize(compressedSize.get())
        );
        coordinatorContext.updateProfileIfPresent(SummaryProfile::setFragmentSerializeTime);

        return serializedFragments;
    }

    private TProtocolFactory fragmentProtocol(BackendWorker worker) {
        Backend backend = worker.getBackend();
        if (!coordinatorContext.requiresSearchAnalyzer
                || (isInternalWorker(worker) && backend.isSearchAnalyzerSupported())) {
            return new TCompactProtocol.Factory();
        }
        return transport -> new SearchAnalyzerGuard(transport, backend.getId());
    }

    // Check the actual wire nodes for this worker during the existing serialization pass.
    // This covers expressions in projections, sinks and nested plans as well as scan predicates.
    private static final class SearchAnalyzerGuard extends TCompactProtocol {
        private final long backendId;
        private boolean expression;
        private boolean nodeType;

        SearchAnalyzerGuard(TTransport transport, long backendId) {
            super(transport);
            this.backendId = backendId;
        }

        @Override
        public void writeStructBegin(TStruct struct) throws TException {
            expression = TExprNode.class.getSimpleName().equals(struct.name);
            super.writeStructBegin(struct);
        }

        @Override
        public void writeFieldBegin(TField field) throws TException {
            nodeType = expression && field.id == TExprNode._Fields.NODE_TYPE.getThriftFieldId();
            super.writeFieldBegin(field);
        }

        @Override
        public void writeI32(int value) throws TException {
            if (nodeType && (value == TExprNodeType.MATCH_PRED_WITH_OPTIONS.getValue()
                    || value == TExprNodeType.SEARCH_EXPR_WITH_ANALYZERS.getValue())) {
                throw new IllegalStateException("MATCH and SEARCH analyzer options require an upgraded backend"
                        + " with a fresh capability heartbeat. Check backend " + backendId);
            }
            super.writeI32(value);
        }
    }

    private record SerializedFragments(ByteString bytes, boolean needsCapability) {
    }

}
