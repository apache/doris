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

package org.apache.doris.system;

import org.apache.doris.common.io.Writable;
import org.apache.doris.service.ExecuteEnv;
import org.apache.doris.service.FeDiskInfo;

import com.google.gson.annotations.SerializedName;

import java.util.List;

/**
 * Frontend heartbeat response contains Frontend's query port, rpc port and current replayed journal id.
 * (http port is supposed to the same, so no need to be carried on heartbeat response)
 */
public class FrontendHbResponse extends HeartbeatResponse implements Writable {
    @SerializedName(value = "name")
    private String name;
    @SerializedName(value = "queryPort")
    private int queryPort;
    @SerializedName(value = "rpcPort")
    private int rpcPort;
    @SerializedName(value = "arrowFlightSqlPort")
    private int arrowFlightSqlPort;
    @SerializedName(value = "replayedJournalId")
    private long replayedJournalId;
    private String version;
    private long feStartTime;
    @SerializedName("processUUID")
    private long processUUID;
    private transient Frontend expectedMember;
    private transient long expectedIdentityVersion;
    private List<FeDiskInfo> diskInfos;
    private String localResourceGroup;
    @SerializedName("rpcPublicKey")
    private String rpcPublicKey;

    public FrontendHbResponse() {
        super(HeartbeatResponse.Type.FRONTEND);
    }

    public FrontendHbResponse(String name, int queryPort, int rpcPort, int arrowFlightSqlPort,
            long replayedJournalId, long hbTime, String version,
            long feStartTime, List<FeDiskInfo> diskInfos,
            long processUUID, String localResourceGroup) {
        super(HeartbeatResponse.Type.FRONTEND);
        this.status = HbStatus.OK;
        this.name = name;
        this.queryPort = queryPort;
        this.rpcPort = rpcPort;
        this.arrowFlightSqlPort = arrowFlightSqlPort;
        this.replayedJournalId = replayedJournalId;
        this.hbTime = hbTime;
        this.version = version;
        this.feStartTime = feStartTime;
        this.diskInfos = diskInfos;
        this.processUUID = processUUID;
        this.localResourceGroup = localResourceGroup;
    }

    public FrontendHbResponse(String name, String errMsg) {
        super(HeartbeatResponse.Type.FRONTEND);
        this.status = HbStatus.BAD;
        this.name = name;
        this.msg = errMsg;
        this.processUUID = ExecuteEnv.getInstance().getProcessUUID();
    }

    public FrontendHbResponse withRpcPublicKey(String key) {
        rpcPublicKey = key;
        return this;
    }

    public FrontendHbResponse forIdentity(Frontend member, long version) {
        expectedMember = member;
        expectedIdentityVersion = version;
        return this;
    }

    public boolean matchesIdentity(Frontend member, long version) {
        return expectedMember == null || expectedMember == member && expectedIdentityVersion == version;
    }

    public String getRpcPublicKey() {
        return rpcPublicKey;
    }

    public String getName() {
        return name;
    }

    public int getQueryPort() {
        return queryPort;
    }

    public int getRpcPort() {
        return rpcPort;
    }

    public int getArrowFlightSqlPort() {
        return arrowFlightSqlPort;
    }

    public long getReplayedJournalId() {
        return replayedJournalId;
    }

    public String getVersion() {
        return version;
    }

    public long getProcessUUID() {
        return processUUID;
    }

    public long getFeStartTime() {
        return feStartTime;
    }

    public List<FeDiskInfo> getDiskInfos() {
        return diskInfos;
    }

    public String getLocalResourceGroup() {
        return localResourceGroup;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(super.toString());
        sb.append(", name: ").append(name);
        sb.append(", version: ").append(version);
        sb.append(", queryPort: ").append(queryPort);
        sb.append(", rpcPort: ").append(rpcPort);
        sb.append(", arrowFlightSqlPort: ").append(arrowFlightSqlPort);
        sb.append(", replayedJournalId: ").append(replayedJournalId);
        sb.append(", feStartTime: ").append(feStartTime);
        sb.append(", processUUID: ").append(processUUID);
        sb.append(", localResourceGroup: ").append(localResourceGroup);
        return sb.toString();
    }

}
