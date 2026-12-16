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

package org.apache.doris.planner;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.analysis.StorageBackend;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.FileFormatConstants;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.storage.S3ResourceCompat;
import org.apache.doris.filesystem.spi.ObjFileSystem;
import org.apache.doris.filesystem.spi.StsCredentials;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TResultFileSink;
import org.apache.doris.thrift.TResultFileSinkOptions;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Map;

public class ResultFileSink extends DataSink {
    private PlanNodeId exchNodeId;
    private final OutFileClause outFileClause;
    private final TResultFileSinkOptions fileSinkOptions;
    private String brokerName;
    private StorageBackend.StorageType storageType;
    private DataPartition outputPartition;
    private TupleId outputTupleId;
    private String header = "";
    private String headerType = "";

    private ResultFileSink(PlanNodeId exchNodeId, OutFileClause outFileClause) {
        this.exchNodeId = exchNodeId;
        this.outFileClause = outFileClause;
        this.fileSinkOptions = outFileClause.toSinkOptions();
        this.brokerName = outFileClause.getBrokerDesc().getName();
        this.storageType = outFileClause.getBrokerDesc().getStorageType();
    }

    //gen header names
    private String genNames(ArrayList<String> headerNames, String columnSeparator, String lineDelimiter) {
        StringBuilder sb = new StringBuilder();
        for (String name : headerNames) {
            sb.append(name).append(columnSeparator);
        }
        String headerName = sb.substring(0, sb.length() - columnSeparator.length());
        headerName += lineDelimiter;
        return headerName;
    }

    public ResultFileSink(PlanNodeId exchNodeId, OutFileClause outFileClause, ArrayList<String> labels) {
        this(exchNodeId, outFileClause);
        if (Util.isCsvFormat(outFileClause.getFileFormatType())) {
            if (outFileClause.getHeaderType().equals(FileFormatConstants.FORMAT_CSV_WITH_NAMES)
                    || outFileClause.getHeaderType().equals(FileFormatConstants.FORMAT_CSV_WITH_NAMES_AND_TYPES)) {
                header = genNames(labels, outFileClause.getColumnSeparator(), outFileClause.getLineDelimiter());
            }
            headerType = outFileClause.getHeaderType();
        }
    }

    public OutFileClause getOutFileClause() {
        return outFileClause;
    }

    public BrokerDesc prepareForExecution(int timeoutSeconds) throws UserException {
        BrokerDesc source = outFileClause.getBrokerDesc();
        if (!outFileClause.shouldAssumeResourceRole()) {
            return source;
        }
        if (timeoutSeconds <= 0) {
            throw new UserException("OUTFILE with an S3 role requires a positive query timeout");
        }

        // BE credential chains differ across versions and prefer static keys over roles.
        // Bind one FE session for cleanup, data and the marker, without changing the planned source.
        StsCredentials session;
        try (ObjFileSystem fs = (ObjFileSystem) FileSystemFactory.getFileSystem(source)) {
            session = fs.getObjStorage().getStsToken(timeoutSeconds);
        } catch (IOException e) {
            throw new UserException("Failed to assume S3 resource role for OUTFILE: " + e.getMessage(), e);
        }
        Map<String, String> properties = source.getBackendConfigProperties();
        properties.remove(S3ResourceCompat.Env.ROLE_ARN);
        properties.remove(S3ResourceCompat.Env.EXTERNAL_ID);
        properties.remove(S3ResourceCompat.Env.CREDENTIALS_PROVIDER_TYPE);
        properties.put(S3ResourceCompat.Env.ACCESS_KEY, session.getAccessKey());
        properties.put(S3ResourceCompat.Env.SECRET_KEY, session.getSecretKey());
        properties.put(S3ResourceCompat.Env.TOKEN, session.getSecurityToken());
        properties.put(S3ResourceCompat.FS_PROVIDER_KEY, "S3");
        BrokerDesc execution = new BrokerDesc(null, properties);
        if (execution.getStorageType() != StorageBackend.StorageType.S3) {
            throw new UserException("Failed to bind S3 session for OUTFILE");
        }
        fileSinkOptions.setBrokerProperties(execution.getBackendConfigProperties());
        return execution;
    }

    public TResultFileSinkOptions getSuccessFileOptions() {
        return fileSinkOptions.deepCopy();
    }

    public String getBrokerName() {
        return brokerName;
    }

    public StorageBackend.StorageType getStorageType() {
        return storageType;
    }

    public void setBrokerAddr(String ip, int port) {
        Preconditions.checkNotNull(fileSinkOptions);
        fileSinkOptions.setBrokerAddresses(Lists.newArrayList(new TNetworkAddress(ip, port)));
    }

    public void setDeleteExistingFiles(boolean deleteExistingFiles) {
        Preconditions.checkNotNull(fileSinkOptions);
        fileSinkOptions.setDeleteExistingFiles(deleteExistingFiles);
    }

    public void setOutputTupleId(TupleId tupleId) {
        outputTupleId = tupleId;
    }

    @Override
    public String getExplainString(String prefix, TExplainLevel explainLevel) {
        StringBuilder strBuilder = new StringBuilder();
        strBuilder.append(prefix);
        strBuilder.append("RESULT FILE SINK\n");
        strBuilder.append("  FILE PATH: " + fileSinkOptions.getFilePath() + "\n");
        strBuilder.append("  STORAGE TYPE: " + storageType.name() + "\n");
        switch (storageType) {
            case BROKER:
                strBuilder.append("  broker name: " + brokerName + "\n");
                break;
            default:
                break;
        }
        return strBuilder.toString();
    }

    @Override
    protected TDataSink toThrift() {
        TDataSink result = new TDataSink(TDataSinkType.RESULT_FILE_SINK);
        TResultFileSink tResultFileSink = new TResultFileSink();
        tResultFileSink.setFileOptions(fileSinkOptions);
        tResultFileSink.setStorageBackendType(storageType.toThrift());
        tResultFileSink.setDestNodeId(exchNodeId.asInt());
        tResultFileSink.setHeaderType(headerType);
        tResultFileSink.setHeader(header);
        if (outputTupleId != null) {
            tResultFileSink.setOutputTupleId(outputTupleId.asInt());
        }
        result.setResultFileSink(tResultFileSink);
        return result;
    }

    @Override
    public PlanNodeId getExchNodeId() {
        return exchNodeId;
    }

    @Override
    public DataPartition getOutputPartition() {
        return outputPartition;
    }
}
