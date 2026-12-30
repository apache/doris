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

import org.apache.doris.common.Config;
import org.apache.doris.common.io.DiskUtils;
import org.apache.doris.qe.ConnectScheduler;
import org.apache.doris.qe.protocol.ClientProtocols;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;

import java.util.ArrayList;
import java.util.List;

// Execute environment, used to save other module, need to singleton
public class ExecuteEnv {
    private static volatile ExecuteEnv INSTANCE;
    private ConnectScheduler scheduler;
    private long startupTime;
    private long processUUID;

    private List<FeDiskInfo> diskInfos;

    private volatile ClientProtocols clientProtocols;

    private ExecuteEnv() {
        scheduler = new ConnectScheduler(Config.qe_max_connection, Config.arrow_flight_max_connections);
        startupTime = System.currentTimeMillis();
        processUUID = System.currentTimeMillis();
        String logDir = Strings.isNullOrEmpty(Config.sys_log_dir) ? System.getenv("LOG_DIR") :
                Config.sys_log_dir;
        diskInfos = new ArrayList<FeDiskInfo>() {{
                add(new FeDiskInfo("meta", Config.meta_dir, DiskUtils.df(Config.meta_dir)));
                add(new FeDiskInfo("log", logDir, DiskUtils.df(logDir)));
                add(new FeDiskInfo("audit-log", Config.audit_log_dir, DiskUtils.df(Config.audit_log_dir)));
                add(new FeDiskInfo("temp", Config.tmp_dir, DiskUtils.df(Config.tmp_dir)));
                add(new FeDiskInfo("deploy", System.getenv("DORIS_HOME"), DiskUtils.df(System.getenv("DORIS_HOME"))));
            }};
    }

    public static ExecuteEnv getInstance() {
        if (INSTANCE == null) {
            synchronized (ExecuteEnv.class) {
                if (INSTANCE == null) {
                    INSTANCE = new ExecuteEnv();
                }
            }
        }
        return INSTANCE;
    }

    public ConnectScheduler getScheduler() {
        return scheduler;
    }

    /** The client protocols of this frontend. {@link FrontendBootstrap} sets them before the Thrift server starts. */
    public ClientProtocols getClientProtocols() {
        Preconditions.checkState(clientProtocols != null, "client protocols are not set");
        return clientProtocols;
    }

    public void setClientProtocols(ClientProtocols clientProtocols) {
        this.clientProtocols = clientProtocols;
    }

    public long getStartupTime() {
        return startupTime;
    }

    public long getProcessUUID() {
        return processUUID;
    }

    public List<FeDiskInfo> getDiskInfos() {
        return this.diskInfos;
    }

    public List<FeDiskInfo> refreshAndGetDiskInfo(boolean refresh) {
        for (FeDiskInfo disk : diskInfos) {
            DiskUtils.Df df = DiskUtils.df(disk.getDir());
            if (df != null) {
                disk.setSpaceInfo(df);
            }
        }
        return diskInfos;
    }
}
