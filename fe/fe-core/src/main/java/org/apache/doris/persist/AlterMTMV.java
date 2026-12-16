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

package org.apache.doris.persist;

import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.job.extensions.mtmv.MTMVTask;
import org.apache.doris.mtmv.BaseTableInfo;
import org.apache.doris.mtmv.MTMVAlterOpType;
import org.apache.doris.mtmv.MTMVPartitionState;
import org.apache.doris.mtmv.MTMVRefreshInfo;
import org.apache.doris.mtmv.MTMVRefreshPartitionSnapshot;
import org.apache.doris.mtmv.MTMVRelation;
import org.apache.doris.mtmv.MTMVStatus;
import org.apache.doris.mtmv.ivm.IvmInfo;
import org.apache.doris.persist.gson.GsonUtils;

import com.google.common.collect.Sets;
import com.google.gson.annotations.SerializedName;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public class AlterMTMV implements Writable {
    @SerializedName("ot")
    private MTMVAlterOpType opType;
    @SerializedName("mn")
    private TableNameInfo mvName;
    @SerializedName("ri")
    private MTMVRefreshInfo refreshInfo;
    @SerializedName("s")
    private MTMVStatus status;
    @SerializedName("nrj")
    private boolean needRebuildJob = false;
    @SerializedName("mp")
    private Map<String, String> mvProperties;
    @SerializedName("t")
    private MTMVTask task;
    @SerializedName("r")
    private MTMVRelation relation;
    @SerializedName("ps")
    private Map<String, MTMVRefreshPartitionSnapshot> partitionSnapshots;
    @SerializedName("ii")
    private IvmInfo ivmInfo;
    @SerializedName("pst")
    private Map<String, MTMVPartitionState> partitionStates;
    // MV partitions whose refresh snapshot the same change dropped; see MTMV.markIvmPartitionsInvalidated.
    @SerializedName("rsp")
    private Set<String> removedSnapshotPartitions;
    // Set when the states above are the entries a change touched rather than the map itself, which a replay
    // merges into the states the MV holds instead of replacing them. A payload written before this member
    // existed carries the whole map, and an absent member reads as false, which is the replacing behavior.
    @SerializedName("mps")
    private boolean mergePartitionStates;
    // Canonical signature of owner data policies applied when materializing rows recorded by this task.
    // Empty string means no policies; "MIXED" means partitions were materialized under different policies.
    @SerializedName("psig")
    private String materializedPolicySignature;
    // Base-table columns referenced by the applied owner data policies (empty when no policies or MIXED).
    @SerializedName("pcol")
    private Map<BaseTableInfo, Set<String>> materializedPolicyColumns;
    // Records whether the MV has an established policy baseline at the time of this ADD_TASK journal entry.
    // Null in journals written by older leaders that did not track policy baselines.
    @SerializedName("mpb")
    private Boolean hasMaterializedPolicyBaseline;

    public AlterMTMV(TableNameInfo mvName, MTMVRefreshInfo refreshInfo, MTMVAlterOpType opType) {
        this.mvName = Objects.requireNonNull(mvName, "require mvName object");
        this.refreshInfo = Objects.requireNonNull(refreshInfo, "require refreshInfo object");
        this.opType = Objects.requireNonNull(opType, "require opType object");
        this.needRebuildJob = true;
    }

    public AlterMTMV(TableNameInfo mvName, MTMVAlterOpType opType) {
        this.mvName = Objects.requireNonNull(mvName, "require mvName object");
        this.opType = Objects.requireNonNull(opType, "require opType object");
    }

    public TableNameInfo getMvName() {
        return mvName;
    }

    public MTMVStatus getStatus() {
        return status;
    }

    public boolean isNeedRebuildJob() {
        return needRebuildJob;
    }

    public MTMVRefreshInfo getRefreshInfo() {
        return refreshInfo;
    }

    public void setMvName(TableNameInfo mvName) {
        this.mvName = mvName;
    }

    public void setRefreshInfo(MTMVRefreshInfo refreshInfo) {
        this.refreshInfo = refreshInfo;
    }

    public void setStatus(MTMVStatus status) {
        this.status = status;
    }

    public void setMvProperties(Map<String, String> mvProperties) {
        this.mvProperties = mvProperties;
    }

    public Map<String, String> getMvProperties() {
        return mvProperties;
    }

    public void setNeedRebuildJob(boolean needRebuildJob) {
        this.needRebuildJob = needRebuildJob;
    }

    public MTMVAlterOpType getOpType() {
        return opType;
    }

    public MTMVTask getTask() {
        return task;
    }

    public void setTask(MTMVTask task) {
        this.task = task;
    }

    public MTMVRelation getRelation() {
        return relation;
    }

    public void setRelation(MTMVRelation relation) {
        this.relation = relation;
    }

    public Map<String, MTMVRefreshPartitionSnapshot> getPartitionSnapshots() {
        return partitionSnapshots;
    }

    public void setPartitionSnapshots(
            Map<String, MTMVRefreshPartitionSnapshot> partitionSnapshots) {
        this.partitionSnapshots = partitionSnapshots;
    }

    public IvmInfo getIvmInfo() {
        return ivmInfo;
    }

    public void setIvmInfo(IvmInfo ivmInfo) {
        this.ivmInfo = ivmInfo == null ? null : new IvmInfo(ivmInfo);
    }

    public Map<String, MTMVPartitionState> getPartitionStates() {
        return partitionStates;
    }

    public void setPartitionStates(Map<String, MTMVPartitionState> partitionStates) {
        this.partitionStates = MTMVPartitionState.copyOf(partitionStates);
    }

    public boolean isMergePartitionStates() {
        return mergePartitionStates;
    }

    public void setMergePartitionStates(boolean mergePartitionStates) {
        this.mergePartitionStates = mergePartitionStates;
    }

    public Set<String> getRemovedSnapshotPartitions() {
        return removedSnapshotPartitions;
    }

    public void setRemovedSnapshotPartitions(Set<String> removedSnapshotPartitions) {
        this.removedSnapshotPartitions = removedSnapshotPartitions == null ? null
                : Sets.newLinkedHashSet(removedSnapshotPartitions);
    }

    public String getMaterializedPolicySignature() {
        return materializedPolicySignature;
    }

    public void setMaterializedPolicySignature(String materializedPolicySignature) {
        this.materializedPolicySignature = materializedPolicySignature;
    }

    public Map<BaseTableInfo, Set<String>> getMaterializedPolicyColumns() {
        return materializedPolicyColumns;
    }

    public void setMaterializedPolicyColumns(Map<BaseTableInfo, Set<String>> materializedPolicyColumns) {
        this.materializedPolicyColumns = materializedPolicyColumns;
    }

    public Boolean getHasMaterializedPolicyBaseline() {
        return hasMaterializedPolicyBaseline;
    }

    public void setHasMaterializedPolicyBaseline(Boolean hasMaterializedPolicyBaseline) {
        this.hasMaterializedPolicyBaseline = hasMaterializedPolicyBaseline;
    }

    @Override
    public String toString() {
        return "AlterMTMV{"
                + "mvName=" + mvName
                + ", refreshInfo=" + refreshInfo
                + ", status=" + status
                + ", needRebuildJob=" + needRebuildJob
                + ", mvProperties=" + mvProperties
                + ", task=" + task
                + ", relation=" + relation
                + '}';
    }

    @Override
    public void write(DataOutput out) throws IOException {
        Text.writeString(out, GsonUtils.GSON.toJson(this));
    }

    public static AlterMTMV read(DataInput in) throws IOException {
        return GsonUtils.GSON.fromJson(Text.readString(in), AlterMTMV.class);
    }

}
