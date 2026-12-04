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
import org.apache.doris.resource.Tag;

import com.google.gson.annotations.SerializedName;

/**
 * Backend heartbeat response contains Backend's be port, http port and brpc port
 */
public class BackendHbResponse extends HeartbeatResponse implements Writable {
    @SerializedName(value = "beId")
    private long beId;
    @SerializedName(value = "bePort")
    private int bePort;
    @SerializedName(value = "httpPort")
    private int httpPort;
    @SerializedName(value = "brpcPort")
    private int brpcPort;
    @SerializedName(value = "arrowFlightSqlPort")
    private int arrowFlightSqlPort;
    @SerializedName(value = "nodeRole")
    private String nodeRole = Tag.VALUE_MIX;

    // We need to broadcast be start time to all frontends,
    // it will be used to check if query on this backend should be canceled.
    @SerializedName(value = "beStartTime")
    private long beStartTime = 0;
    private String host;
    private String version = "";
    private long fragmentNum;
    private long lastFragmentUpdateTime;
    @SerializedName(value = "isShutDown")
    private boolean isShutDown = false;
    // The physical memory available for use by BE.
    private long beMemory = 0;
    @SerializedName("supportsPaimonRustReader")
    private boolean supportsPaimonRustReader;
    @SerializedName("paimonRustReaderVersion")
    private int paimonRustReaderVersion;
    @SerializedName("supportsPaimonRustWriter")
    private boolean supportsPaimonRustWriter;
    @SerializedName("supportsNativeFileEncryption")
    private boolean supportsNativeFileEncryption;
    @SerializedName("supportsLanceApproxMode")
    private boolean supportsLanceApproxMode;
    @SerializedName("nativeFileEncryptionVersion")
    private int nativeFileEncryptionVersion;
    @SerializedName("supportsNativeAvroReader")
    private boolean supportsNativeAvroReader;

    public BackendHbResponse() {
        super(HeartbeatResponse.Type.BACKEND);
    }

    public BackendHbResponse(long beId, int bePort, int httpPort, int brpcPort, long hbTime, long beStartTime,
            String version, String nodeRole, long fragmentNum, long lastFragmentUpdateTime,
            boolean isShutDown, int arrowFlightSqlPort) {
        super(HeartbeatResponse.Type.BACKEND);
        this.beId = beId;
        this.status = HbStatus.OK;
        this.bePort = bePort;
        this.httpPort = httpPort;
        this.brpcPort = brpcPort;
        this.hbTime = hbTime;
        this.beStartTime = beStartTime;
        this.version = version;
        this.nodeRole = nodeRole;
        this.fragmentNum = fragmentNum;
        this.lastFragmentUpdateTime = lastFragmentUpdateTime;
        this.isShutDown = isShutDown;
        this.arrowFlightSqlPort = arrowFlightSqlPort;
    }

    public BackendHbResponse(long beId, int bePort, int httpPort, int brpcPort, long hbTime, long beStartTime,
            String version, String nodeRole, long fragmentNum, long lastFragmentUpdateTime,
            boolean isShutDown, int arrowFlightSqlPort, long beMemory) {
        super(HeartbeatResponse.Type.BACKEND);
        this.beId = beId;
        this.status = HbStatus.OK;
        this.bePort = bePort;
        this.httpPort = httpPort;
        this.brpcPort = brpcPort;
        this.hbTime = hbTime;
        this.beStartTime = beStartTime;
        this.version = version;
        this.nodeRole = nodeRole;
        this.fragmentNum = fragmentNum;
        this.lastFragmentUpdateTime = lastFragmentUpdateTime;
        this.isShutDown = isShutDown;
        this.arrowFlightSqlPort = arrowFlightSqlPort;
        this.beMemory = beMemory;
    }

    public BackendHbResponse(long beId, String host, long lastHbTime, String errMsg) {
        super(HeartbeatResponse.Type.BACKEND);
        this.status = HbStatus.BAD;
        this.beId = beId;
        this.host = host;
        this.hbTime = lastHbTime;
        this.msg = errMsg;
    }

    public long getFragmentNum() {
        return fragmentNum;
    }

    public long getLastFragmentUpdateTime() {
        return lastFragmentUpdateTime;
    }

    public long getBeId() {
        return beId;
    }

    public int getBePort() {
        return bePort;
    }

    public int getHttpPort() {
        return httpPort;
    }

    public int getBrpcPort() {
        return brpcPort;
    }

    public int getArrowFlightSqlPort() {
        return arrowFlightSqlPort;
    }

    public long getBeStartTime() {
        return beStartTime;
    }

    public String getVersion() {
        return version;
    }

    public String getNodeRole() {
        return nodeRole;
    }

    public boolean isShutDown() {
        return isShutDown;
    }

    public long getBeMemory() {
        return beMemory;
    }

    public int getPaimonRustReaderVersion() {
        return paimonRustReaderVersion;
    }

    public void setPaimonRustReaderVersion(int version) {
        paimonRustReaderVersion = version;
    }

    public boolean isPaimonRustWriterSupported() {
        return supportsPaimonRustWriter;
    }

    public void setPaimonRustWriterSupported(boolean supported) {
        supportsPaimonRustWriter = supported;
    }

    public boolean isPaimonRustReaderSupported() {
        return supportsPaimonRustReader;
    }

    public void setPaimonRustReaderSupported(boolean supported) {
        this.supportsPaimonRustReader = supported;
    }

    public boolean isLanceApproxModeSupported() {
        return supportsLanceApproxMode;
    }

    public void setLanceApproxModeSupported(boolean supported) {
        this.supportsLanceApproxMode = supported;
    }

    public boolean isNativeFileEncryptionSupported() {
        return supportsNativeFileEncryption;
    }

    public int getNativeFileEncryptionVersion() {
        return nativeFileEncryptionVersion;
    }

    public void setNativeFileEncryptionVersion(int version) {
        nativeFileEncryptionVersion = version;
    }

    public boolean isNativeAvroReaderSupported() {
        return supportsNativeAvroReader;
    }

    public void setNativeAvroReaderSupported(boolean supported) {
        supportsNativeAvroReader = supported;
    }

    public void setNativeFileEncryptionSupported(boolean supported) {
        supportsNativeFileEncryption = supported;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(super.toString());
        sb.append(", beId: ").append(beId);
        sb.append(", beHost: ").append(host);
        sb.append(", bePort: ").append(bePort);
        sb.append(", httpPort: ").append(httpPort);
        sb.append(", brpcPort: ").append(brpcPort);
        sb.append(", arrowFlightSqlPort: ").append(arrowFlightSqlPort);
        return sb.toString();
    }

}
