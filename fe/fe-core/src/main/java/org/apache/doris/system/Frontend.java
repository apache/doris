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

import org.apache.doris.catalog.Env;
import org.apache.doris.common.Config;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.ha.BDBHA;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.service.FeDiskInfo;
import org.apache.doris.system.HeartbeatResponse.HbStatus;
import org.apache.doris.system.SystemInfoService.HostInfo;

import com.google.gson.annotations.SerializedName;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.List;
import java.util.Objects;

public class Frontend implements Writable {
    @SerializedName("rpcPublicKey")
    private volatile String rpcPublicKey;

    @SerializedName("role")
    private FrontendNodeType role;
    // nodeName = ip:port_timestamp
    @SerializedName("nodeName")
    private String nodeName;
    @SerializedName(value = "host", alternate = {"ip"})
    private volatile String host;
    // used for getIpByHostname
    @SerializedName("editLogPort")
    private int editLogPort;
    @SerializedName("cloudUniqueId")
    private String cloudUniqueId;

    private String version;
    private transient String localResourceGroup = "";

    private int queryPort;
    @SerializedName("rpcPort")
    private volatile int rpcPort;
    private transient long rpcIdentityVersion;
    private int arrowFlightSqlPort;

    // SHOW FRONTENDS reads this position concurrently with heartbeat and journal replay updates.
    private volatile long replayedJournalId;
    private long lastStartupTime;
    private long lastUpdateTime;
    private long liveSince;
    private String heartbeatErrMsg = "";
    private List<FeDiskInfo> diskInfos;

    private boolean isAlive = false;

    @SerializedName("processUUID")
    private volatile long processUUID = 0;

    public Frontend() {
    }

    public Frontend(FrontendNodeType role, String nodeName, String host, int editLogPort) {
        this(role, nodeName, host, "", editLogPort);
    }

    public Frontend(FrontendNodeType role, String nodeName, String host, String hostName, int editLogPort) {
        this.role = role;
        this.nodeName = nodeName;
        this.host = host;
        this.editLogPort = editLogPort;
    }

    public FrontendNodeType getRole() {
        return this.role;
    }

    public String getRpcPublicKey() {
        return rpcPublicKey;
    }

    public String getHost() {
        return this.host;
    }

    public String getVersion() {
        return version;
    }

    public String getLocalResourceGroup() {
        return localResourceGroup;
    }

    public String getNodeName() {
        return nodeName;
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

    public boolean isAlive() {
        return isAlive;
    }

    public void setIsAlive(boolean isAlive) {
        this.isAlive = isAlive;
    }

    public int getEditLogPort() {
        return this.editLogPort;
    }

    public long getReplayedJournalId() {
        return replayedJournalId;
    }

    public String getHeartbeatErrMsg() {
        return heartbeatErrMsg;
    }

    public long getLastStartupTime() {
        return lastStartupTime;
    }

    public long getProcessUUID() {
        return processUUID;
    }

    public long getLastUpdateTime() {
        return lastUpdateTime;
    }

    public long getLiveSince() {
        return liveSince;
    }

    public List<FeDiskInfo> getDiskInfos() {
        return diskInfos;
    }

    public void setCloudUniqueId(String cloudUniqueId) {
        this.cloudUniqueId = cloudUniqueId;
    }

    public void setLocalResourceGroup(String localResourceGroup) {
        this.localResourceGroup = localResourceGroup;
    }

    public String getCloudUniqueId() {
        return cloudUniqueId;
    }

    /**
     * handle Frontend's heartbeat response. Because the replayed journal id is very likely to be
     * changed at each heartbeat response, so we simple return true if the heartbeat status is OK.
     * But if heartbeat status is BAD, only return true if it is the first time to transfer from
     * alive to dead.
     */
    public boolean handleHbResponse(FrontendHbResponse hbResponse, boolean isReplay) {
        // A reverse registration can supersede a ping that is still in flight.
        if (!isReplay && !hbResponse.matchesIdentity(this, rpcIdentityVersion)) {
            return false;
        }
        boolean isChanged = false;
        if (hbResponse.getStatus() == HbStatus.OK) {
            if (!isAlive && !isReplay && Config.edit_log_type.equalsIgnoreCase("bdb")) {
                BDBHA bdbha = (BDBHA) Env.getCurrentEnv().getHaProtocol();
                bdbha.removeUnReadyElectableNode(nodeName, Env.getCurrentEnv().getFollowerCount());
            }
            if (!isAlive) {
                liveSince = System.currentTimeMillis();
            }

            isAlive = true;
            version = hbResponse.getVersion();
            queryPort = hbResponse.getQueryPort();
            if (rpcPort != hbResponse.getRpcPort() || processUUID != hbResponse.getProcessUUID()
                    || !Objects.equals(rpcPublicKey, hbResponse.getRpcPublicKey())) {
                rpcIdentityVersion++;
            }
            rpcPort = hbResponse.getRpcPort();
            arrowFlightSqlPort = hbResponse.getArrowFlightSqlPort();
            replayedJournalId = hbResponse.getReplayedJournalId();
            // Replace the process key even when it disappears after a downgrade. Keeping an old
            // key would continue authorizing requests from a process that no longer owns this FE.
            rpcPublicKey = hbResponse.getRpcPublicKey();
            lastUpdateTime = hbResponse.getHbTime();
            heartbeatErrMsg = "";
            lastStartupTime = hbResponse.getFeStartTime();
            diskInfos = hbResponse.getDiskInfos();
            if (hbResponse.getLocalResourceGroup() != null) {
                setLocalResourceGroup(hbResponse.getLocalResourceGroup());
            }
            isChanged = true;
            processUUID = hbResponse.getProcessUUID();
        } else {
            // A non-master node disconnected.
            // Set startUUID to zero, and be's heartbeat mgr will ignore this hb,
            // so that its cancel worker will not cancel queries from this fe immediately
            // until it receives a valid start UUID.
            processUUID = 0;
            if (isAlive) {
                isAlive = false;
                isChanged = true;
            }
            heartbeatErrMsg = hbResponse.getMsg() == null ? "Unknown error" : hbResponse.getMsg();
            setLocalResourceGroup("");
        }
        return isChanged;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        String json = GsonUtils.GSON.toJson(this);
        Text.writeString(out, json);
    }

    public static Frontend read(DataInput in) throws IOException {
        String json = Text.readString(in);
        return GsonUtils.GSON.fromJson(json, Frontend.class);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append("name: ").append(nodeName).append(", role: ").append(role.name());
        sb.append(", ").append(host).append(":").append(editLogPort);
        sb.append(", is alive: ").append(isAlive);
        return sb.toString();
    }

    public long getRpcIdentityVersion() {
        return rpcIdentityVersion;
    }

    public void setHost(String host) {
        if (!Objects.equals(this.host, host)) {
            rpcIdentityVersion++;
        }
        this.host = host;
    }

    public HostInfo toHostInfo() {
        return new HostInfo(host, editLogPort);
    }

    public boolean isOldStyleNodeName() {
        return nodeName.equals(host + "_" + editLogPort);
    }
}
