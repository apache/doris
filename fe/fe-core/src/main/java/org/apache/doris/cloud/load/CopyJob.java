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

package org.apache.doris.cloud.load;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.DdlException;
import org.apache.doris.load.EtlJobType;
import org.apache.doris.load.FailMsg;
import org.apache.doris.load.loadv2.LoadJobFinalOperation;

import com.google.gson.annotations.SerializedName;
import lombok.Getter;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Legacy COPY metadata read during image and journal replay. */
public class CopyJob extends CloudBrokerLoadJob {
    private static final String TABLE_NAME_KEY = "TableName";

    @SerializedName("cid")
    @Getter
    private String copyId;
    @SerializedName("lfp")
    private String loadFilePaths = "";
    @SerializedName("pty")
    private Map<String, String> properties = new HashMap<>();

    public CopyJob() {
        super(EtlJobType.COPY);
    }

    @Override
    public void analyze() {
        // The master analyzes recovered pending jobs before submitting them.
        cancelJobWithoutCheck(new FailMsg(FailMsg.CancelType.LOAD_RUN_FAIL, "COPY INTO is no longer supported"),
                true, true);
    }

    @Override
    protected List<Comparable> getShowInfoUnderLock() throws DdlException {
        List<Comparable> showInfos = new ArrayList<>();
        showInfos.add(getCopyId());
        showInfos.addAll(super.getShowInfoUnderLock());
        // table name
        showInfos.add(getTableName());
        showInfos.add(loadFilePaths);
        return showInfos;
    }

    @Override
    protected void logFinalOperation() {
        Env.getCurrentEnv().getEditLog().logEndLoadJob(getLoadJobFinalOperation());
    }

    @Override
    public void unprotectReadEndOperation(LoadJobFinalOperation loadJobFinalOperation) {
        super.unprotectReadEndOperation(loadJobFinalOperation);
        this.copyId = loadJobFinalOperation.getCopyId();
        this.loadFilePaths = loadJobFinalOperation.getLoadFilePaths();
        this.properties.putAll(loadJobFinalOperation.getProperties());
    }

    @Override
    protected LoadJobFinalOperation getLoadJobFinalOperation() {
        return new LoadJobFinalOperation(id, loadingStatus, progress, loadStartTimestamp,
                finishTimestamp, state, failMsg, copyId, loadFilePaths, properties);
    }

    public String getTableName() {
        return properties.containsKey(TABLE_NAME_KEY) ? properties.get(TABLE_NAME_KEY) : "";
    }

}
