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

import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionGenTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.common.util.Util;
import org.apache.doris.connector.ConnectorBackendCapabilities;
import org.apache.doris.datasource.property.fileformat.FileFormatProperties;
import org.apache.doris.datasource.scan.FileQueryScanNode;
import org.apache.doris.datasource.scan.TableFormatType;
import org.apache.doris.datasource.split.FileSplit;
import org.apache.doris.datasource.split.FileSplit.FileSplitCreator;
import org.apache.doris.datasource.split.FileSplitter;
import org.apache.doris.foundation.format.AvroFileSplitSize;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.tablefunction.ExternalFileTableValuedFunction;
import org.apache.doris.tablefunction.LocalTableValuedFunction;
import org.apache.doris.thrift.TBrokerFileStatus;
import org.apache.doris.thrift.TColumnCategory;
import org.apache.doris.thrift.TFileAttributes;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.google.common.collect.Lists;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class TVFScanNode extends FileQueryScanNode {
    private static final Logger LOG = LogManager.getLogger(TVFScanNode.class);

    private final ExternalFileTableValuedFunction tableValuedFunction;
    private final FunctionGenTable table;

    /**
     * External file scan node for table value function
     * needCheckColumnPriv: Some of ExternalFileScanNode do not need to check column priv
     * eg: s3 tvf
     * These scan nodes do not have corresponding catalog/database/table info, so no need to do priv check
     */
    public TVFScanNode(PlanNodeId id, TupleDescriptor desc, boolean needCheckColumnPriv, SessionVariable sv,
            ScanContext scanContext) {
        super(id, desc, "TVF_SCAN_NODE", scanContext, needCheckColumnPriv, sv);
        table = (FunctionGenTable) this.desc.getTable();
        tableValuedFunction = (ExternalFileTableValuedFunction) table.getTvf();
    }

    @Override
    protected void initBackendPolicy() throws UserException {
        List<String> preferLocations = new ArrayList<>();
        if (tableValuedFunction instanceof LocalTableValuedFunction) {
            // For local tvf, the backend was specified by backendId
            Long backendId = ((LocalTableValuedFunction) tableValuedFunction).getBackendId();
            if (backendId != -1) {
                // User has specified the backend, only use that backend
                // Otherwise, use all backends for shared storage.
                Backend backend = Env.getCurrentSystemInfo().getBackend(backendId);
                if (backend == null) {
                    throw new UserException("Backend " + backendId + " does not exist");
                }
                preferLocations.add(backend.getHost());
            }
        }
        backendPolicy.init(preferLocations);
        // A successful schema RPC says nothing about the other possible scan targets.
        if (getFileFormatType() == TFileFormatType.FORMAT_AVRO && !isFileStreamType()) {
            ConnectorBackendCapabilities.requireNativeAvro(backendPolicy.getBackends());
        }
        numNodes = backendPolicy.numBackends();
    }

    @Override
    public TFileAttributes getFileAttributes() {
        return tableValuedFunction.getFileAttributes();
    }

    @Override
    public TFileFormatType getFileFormatType() throws DdlException, MetaNotFoundException {
        return tableValuedFunction.getTFileFormatType();
    }

    @Override
    protected TFileCompressType getFileCompressType(FileSplit fileSplit) throws UserException {
        TFileCompressType fileCompressType = tableValuedFunction.getTFileCompressType();
        return Util.getOrInferCompressType(fileCompressType, fileSplit.getPathString());
    }

    @Override
    public boolean isFileStreamType() {
        return tableValuedFunction.getTFileType() == TFileType.FILE_STREAM;
    }

    @Override
    public Map<String, String> getLocationProperties() {
        return tableValuedFunction.getBackendConnectProperties();
    }

    @Override
    public List<String> getPathPartitionKeys() {
        return tableValuedFunction.getPathPartitionKeys();
    }

    @Override
    public TableIf getTargetTable() {
        return table;
    }

    @Override
    public List<Split> getSplits(int numBackends) throws UserException {
        List<Split> splits = Lists.newArrayList();
        if (tableValuedFunction.getTFileType() == TFileType.FILE_STREAM) {
            return splits;
        }

        List<TBrokerFileStatus> fileStatuses = tableValuedFunction.getFileStatuses();

        // Avoid splitting only for table-level COUNT(*). COUNT(column) still reads column data.
        boolean needSplit = true;
        if (isTableLevelCountStarPushdown()) {
            int parallelNum = sessionVariable.getParallelExecInstanceNum(scanContext.getClusterName());
            int totalFileNum = fileStatuses.size();
            needSplit = FileSplitter.needSplitForCountPushdown(parallelNum, numBackends, totalFileNum);
        }

        boolean formatSplittable = isFormatSplittable();
        long targetFileSplitSize = determineTargetFileSplitSize(fileStatuses);
        boolean avro = getFileFormatType() == TFileFormatType.FORMAT_AVRO;

        for (TBrokerFileStatus fileStatus : fileStatuses) {
            try {
                // A chunked HTTP body has no HEAD length. Keep it as one open-ended OCF range.
                if (avro && tableValuedFunction.getTFileType() == TFileType.FILE_HTTP && fileStatus.getSize() < 0) {
                    splits.add(new FileSplit(LocationPath.of(fileStatus.getPath()), 0, -1, -1,
                            fileStatus.getModificationTime(), null, null));
                    continue;
                }
                splits.addAll(fileSplitter.splitFile(
                        LocationPath.of(fileStatus.getPath()),
                        avro ? AvroFileSplitSize.bounded(fileStatus.getSize(), targetFileSplitSize)
                                : targetFileSplitSize,
                        null,
                        fileStatus.getSize(),
                        fileStatus.getModificationTime(),
                        fileStatus.isSplitable && needSplit && formatSplittable,
                        tableValuedFunction.getTFileCompressType(),
                        null,
                        FileSplitCreator.DEFAULT));
            } catch (IOException e) {
                LOG.warn("get file split failed for TVF: {}", fileStatus.getPath(), e);
                throw new UserException(e);
            }
        }
        return splits;
    }

    private boolean isFormatSplittable() {
        TFileFormatType format = tableValuedFunction.getTFileFormatType();
        if (format == TFileFormatType.FORMAT_JSON) {
            // Document mode parses each range as a complete JSON value, including implicit array mode.
            return getFileAttributes().isReadJsonByLine();
        }
        if (Util.isCsvFormat(format) || format == TFileFormatType.FORMAT_TEXT) {
            TFileAttributes attributes = getFileAttributes();
            if (Util.isCsvFormat(format) && attributes.getTextParams().getEnclose() != 0) {
                // A byte boundary may lie inside a quoted multiline field; ranges cannot recover quote state.
                return false;
            }
            int skippedLines = attributes.getSkipLines();
            // Header modes override skip_lines in the reader.
            if (FileFormatProperties.FORMAT_CSV_WITH_NAMES.equalsIgnoreCase(attributes.getHeaderType())) {
                skippedLines = 1;
            } else if (FileFormatProperties.FORMAT_CSV_WITH_NAMES_AND_TYPES
                    .equalsIgnoreCase(attributes.getHeaderType())) {
                skippedLines = 2;
            }
            // Non-first ranges skip one partial record, but cannot consume a remaining multi-record prefix.
            return skippedLines <= 1;
        }
        return true;
    }

    @Override
    protected TColumnCategory classifyColumn(SlotDescriptor slot, List<String> partitionKeys) {
        if (slot.getColumn().getName().startsWith(Column.GLOBAL_ROWID_COL)) {
            return TColumnCategory.SYNTHESIZED;
        }
        return super.classifyColumn(slot, partitionKeys);
    }

    @Override
    protected long coarseSplitSizeForBeRefinement() {
        // HTTP discovery has no stable mtime/version. BE refuses refinement for that identity,
        // so a coarse FE range would lose the parallelism supplied by legacy byte ranges.
        return tableValuedFunction.getTFileType() == TFileType.FILE_HTTP
                ? -1 : super.coarseSplitSizeForBeRefinement();
    }

    private long determineTargetFileSplitSize(List<TBrokerFileStatus> fileStatuses) throws UserException {
        TFileFormatType format = getFileFormatType();
        long explicitSize = sessionVariable.getFileSplitSize();
        if (explicitSize > 0 && format != TFileFormatType.FORMAT_AVRO) {
            return selectFeSplitSizeForBe(explicitSize, format,
                    !isTableLevelCountStarPushdown());
        }
        long result = sessionVariable.getMaxInitialSplitSize();
        long totalFileSize = 0;
        boolean exceedInitialThreshold = false;
        for (TBrokerFileStatus fileStatus : fileStatuses) {
            totalFileSize += fileStatus.getSize();
            if (!exceedInitialThreshold
                    && totalFileSize >= sessionVariable.getMaxSplitSize() * sessionVariable.getMaxInitialSplitNum()) {
                exceedInitialThreshold = true;
            }
        }
        if (explicitSize > 0) {
            // Avro has no BE refinement: honor the FE request and retain its descriptor cap.
            result = explicitSize;
        } else if (exceedInitialThreshold) {
            result = sessionVariable.getMaxSplitSize();
        }
        result = selectFeSplitSizeForBe(result, format, !isTableLevelCountStarPushdown());
        // Coarse sizing must not replace the independent non-batch FE memory bound. For example,
        // max_file_split_num=1 still keeps a 2 GiB file whole with the 512 MiB coarse target.
        return applyMaxFileSplitNumLimit(result, totalFileSize);
    }

    @Override
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
        if (split instanceof FileSplit) {
            TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
            tableFormatFileDesc.setTableFormatType(TableFormatType.TVF.value());
            rangeDesc.setTableFormatParams(tableFormatFileDesc);
        }
    }

    @Override
    public int getNumInstances() {
        return scanRangeLocations.size();
    }
}
