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

package org.apache.doris.datasource.tvf.source;

import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.scan.ExternalScanNode;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.Backend;
import org.apache.doris.tablefunction.MetadataTableValuedFunction;
import org.apache.doris.tablefunction.PartitionValuesTableValuedFunction;
import org.apache.doris.thrift.TMetaScanNode;
import org.apache.doris.thrift.TMetaScanRange;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPlanNode;
import org.apache.doris.thrift.TPlanNodeType;
import org.apache.doris.thrift.TScanRange;
import org.apache.doris.thrift.TScanRangeLocation;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TTypeDesc;
import org.apache.doris.thrift.TUserIdentity;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import java.util.HashSet;
import java.util.List;

public class MetadataScanNode extends ExternalScanNode {

    private final MetadataTableValuedFunction tvf;
    private List<TTypeDesc> partitionValueTypes;
    private boolean initedScanRangeLocations = false;
    private final List<TScanRangeLocations> scanRangeLocations = Lists.newArrayList();

    public MetadataScanNode(PlanNodeId id, TupleDescriptor desc, MetadataTableValuedFunction tvf,
            ScanContext scanContext) {
        super(id, desc, "METADATA_SCAN_NODE", scanContext, false);
        this.tvf = tvf;
    }

    @Override
    public void finalizeForNereids() throws UserException {
        super.finalizeForNereids();
        // EXPLAIN also needs to validate the pruned slots, before ranges are requested.
        if (tvf instanceof PartitionValuesTableValuedFunction) {
            partitionValueTypes = ((PartitionValuesTableValuedFunction) tvf).projectedTypes(desc.getSlots());
        }
    }

    @Override
    protected void toThrift(TPlanNode planNode) {
        planNode.setNodeType(TPlanNodeType.META_SCAN_NODE);
        TMetaScanNode metaScanNode = new TMetaScanNode();
        metaScanNode.setTupleId(desc.getId().asInt());
        metaScanNode.setMetadataType(this.tvf.getMetadataType());
        TUserIdentity tCurrentUser = ConnectContext.get().getCurrentUserIdentityForRpc();
        metaScanNode.setCurrentUserIdent(tCurrentUser);
        // SU narrowing: carry the session's active role subset so the BE->FE metadata requests
        // narrow their privilege checks to the same set the session sees; null = not narrowed.
        if (ConnectContext.get().isSessionRoleNarrowed()) {
            metaScanNode.setCurrentRoles(new HashSet<>(ConnectContext.get().getSessionRoleOverride()));
        }
        planNode.setMetaScanNode(metaScanNode);
    }

    @Override
    protected void createScanRangeLocations() {
        List<String> requiredFields = desc.getSlots().stream()
                .map(slot -> slot.getColumn().getName())
                .collect(java.util.stream.Collectors.toList());
        TMetaScanRange metaScanRange = tvf.getMetaScanRange(requiredFields);
        if (metaScanRange.isSetPartitionValuesParams()) {
            metaScanRange.getPartitionValuesParams().setProjectedTypes(Preconditions.checkNotNull(partitionValueTypes));
        }

        if (!metaScanRange.isSetSerializedSplits()) {
            // no need to split ranges to send to backends
            TScanRangeLocation location = new TScanRangeLocation();
            Backend backend = backendPolicy.getNextBe();
            location.setBackendId(backend.getId());
            location.setServer(new TNetworkAddress(backend.getHost(), backend.getBePort()));

            TScanRange scanRange = new TScanRange();
            scanRange.setMetaScanRange(metaScanRange);

            TScanRangeLocations locations = new TScanRangeLocations();
            locations.addToLocations(location);
            locations.setScanRange(scanRange);

            scanRangeLocations.add(locations);
        } else {
            // need to split ranges to send to backends
            List<String> splits = metaScanRange.getSerializedSplits();
            int maxConcurrency = ConnectContext.get().getSessionVariable().getMaxScannersConcurrency();
            int targetRanges = backendPolicy.numBackends() * Math.max(1, maxConcurrency);
            int splitsPerRange = (int) Math.ceil((double) splits.size() / targetRanges);
            for (int from = 0; from < splits.size(); from += splitsPerRange) {
                int to = Math.min(from + splitsPerRange, splits.size());
                Backend backend = backendPolicy.getNextBe();

                TMetaScanRange subRange = metaScanRange.deepCopy();
                subRange.setSerializedSplits(splits.subList(from, to));

                TScanRangeLocation location = new TScanRangeLocation();
                location.setBackendId(backend.getId());
                location.setServer(new TNetworkAddress(backend.getHost(), backend.getBePort()));

                TScanRange scanRange = new TScanRange();
                scanRange.setMetaScanRange(subRange);

                TScanRangeLocations locations = new TScanRangeLocations();
                locations.addToLocations(location);
                locations.setScanRange(scanRange);

                scanRangeLocations.add(locations);
            }
        }
    }

    @Override
    public List<TScanRangeLocations> getScanRangeLocations(long maxScanRangeLength) {
        if (!initedScanRangeLocations) {
            // delay createScanRangeLocations in getScanRangeLocations to keep desc has been
            // projected
            createScanRangeLocations();
            initedScanRangeLocations = true;
        }
        return scanRangeLocations;
    }
}
