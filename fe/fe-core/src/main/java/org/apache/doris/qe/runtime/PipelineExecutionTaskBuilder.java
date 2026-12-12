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
import org.apache.doris.system.Backend;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TPipelineFragmentParams;
import org.apache.doris.thrift.TPipelineFragmentParamsList;
import org.apache.doris.thrift.TPipelineInstanceParams;
import org.apache.doris.thrift.TUniqueId;

import com.google.common.collect.Maps;
import com.google.protobuf.ByteString;
import org.apache.thrift.protocol.TCompactProtocol.Factory;

import java.util.HashSet;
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

        checkWorkerCapabilities(workerToFragmentsParam);
        Map<DistributedPlanWorker, ByteString> workerToSerializeFragments = serializeFragments(workerToFragmentsParam);

        Map<BackendWorker, MultiFragmentsPipelineTask> fragmentTasks = Maps.newLinkedHashMap();
        for (Entry<DistributedPlanWorker, TPipelineFragmentParamsList> kv :
                workerToFragmentsParam.entrySet()) {
            BackendWorker worker = (BackendWorker) kv.getKey();
            TPipelineFragmentParamsList fragmentParamsList = kv.getValue();
            ByteString serializeFragments = workerToSerializeFragments.get(worker);

            Backend backend = worker.getBackend();
            fragmentTasks.put(
                    worker,
                    new MultiFragmentsPipelineTask(
                            coordinatorContext,
                            backend,
                            coordinatorContext.getBackendRpcTarget(worker),
                            serializeFragments,
                            buildSingleFragmentPipelineTask(
                                    coordinatorContext.executionProfile, backend, fragmentParamsList)
                    )
            );
        }
        return fragmentTasks;
    }

    // A scan's candidate backends need not include the workers assigned to a separate sink fragment.
    // Verify the actual execution graph before sending any fragment, including its non-sink workers.
    static void checkWorkerCapabilities(Map<DistributedPlanWorker, TPipelineFragmentParamsList> workers) {
        Set<String> requiredCapabilities = new HashSet<>();
        for (TPipelineFragmentParamsList fragments : workers.values()) {
            for (TPipelineFragmentParams params : fragments.getParamsList()) {
                if (!params.isSetFragment() || !params.getFragment().isSetOutputSink()) {
                    continue;
                }
                TDataSink sink = params.getFragment().getOutputSink();
                if (sink.isSetRequiredWorkerCapability()) {
                    requiredCapabilities.add(sink.getRequiredWorkerCapability());
                }
            }
        }
        for (String required : requiredCapabilities) {
            for (DistributedPlanWorker worker : workers.keySet()) {
                Backend backend = ((BackendWorker) worker).getBackend();
                if (!backend.getConnectorCapabilities().contains(required)) {
                    throw new IllegalStateException("Backend " + backend.getId() + " does not support " + required
                            + ". Upgrade all participating backends.");
                }
            }
        }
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

    private Map<DistributedPlanWorker, ByteString> serializeFragments(
            Map<DistributedPlanWorker, TPipelineFragmentParamsList> workerToFragmentsParam) {

        AtomicLong compressedSize = new AtomicLong(0);
        Map<DistributedPlanWorker, ByteString> serializedFragments = workerToFragmentsParam.entrySet()
                .parallelStream()
                .map(kv -> {
                    try {
                        FileScanEncryptionGuard.checkFragments(kv.getValue(), isInternalWorker(kv.getKey()));
                        ByteString serializeString =
                                new TFastSerializer(1024, new Factory()).serialize(kv.getValue());
                        return Pair.of(kv.getKey(), serializeString);
                    } catch (Throwable t) {
                        throw new IllegalStateException(t.getMessage(), t);
                    }
                })
                .peek(kv -> compressedSize.addAndGet(kv.second.size()))
                .collect(Collectors.toMap(Pair::key, Pair::value));

        coordinatorContext.updateProfileIfPresent(
                profile -> profile.updateFragmentCompressedSize(compressedSize.get())
        );
        coordinatorContext.updateProfileIfPresent(SummaryProfile::setFragmentSerializeTime);

        return serializedFragments;
    }
}
