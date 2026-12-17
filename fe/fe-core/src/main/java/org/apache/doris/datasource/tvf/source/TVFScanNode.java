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
import org.apache.doris.catalog.FunctionGenTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.MetaNotFoundException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.FileQueryScanNode;
import org.apache.doris.datasource.FileSplit;
import org.apache.doris.datasource.FileSplit.FileSplitCreator;
import org.apache.doris.datasource.FileSplitter;
import org.apache.doris.datasource.TableFormatType;
import org.apache.doris.datasource.lance.source.LanceScanNode;
import org.apache.doris.datasource.lance.source.LanceSplit;
import org.apache.doris.datasource.lance.source.LanceSplitBuilder;
import org.apache.doris.datasource.lance.storage.LanceStorageOptions;
import org.apache.doris.datasource.property.fileformat.FileFormatProperties;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.spi.Split;
import org.apache.doris.statistics.StatisticalType;
import org.apache.doris.tablefunction.ExternalFileTableValuedFunction;
import org.apache.doris.thrift.TBrokerFileStatus;
import org.apache.doris.thrift.TFileAttributes;
import org.apache.doris.thrift.TFileCompressType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TLanceFileDesc;
import org.apache.doris.thrift.TLanceScanParams;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.google.common.collect.Lists;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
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
        super(id, desc, "TVF_SCAN_NODE", StatisticalType.TVF_SCAN_NODE, scanContext, needCheckColumnPriv, sv);
        table = (FunctionGenTable) this.desc.getTable();
        tableValuedFunction = (ExternalFileTableValuedFunction) table.getTvf();
    }

    @Override
    protected void initBackendPolicy() throws UserException {
        long backendId = tableValuedFunction.getBackendIdForExecution();
        if (backendId != -1) {
            backendPolicy.initWithBackendId(backendId);
            numNodes = backendPolicy.numBackends();
            return;
        }
        backendPolicy.init();
        numNodes = backendPolicy.numBackends();
        if (tableValuedFunction.isLanceFormat()) {
            boolean requiresCurrentReader = desc.getSlots().stream()
                    .anyMatch(slot -> slot.getColumn() != null
                            && tableValuedFunction.requiresCurrentLanceReader(
                                    slot.getColumn().getName()));
            LanceScanNode.checkAdditionalTypeBackendCompatibility(
                    requiresCurrentReader, backendPolicy.getBackends());
        }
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
    protected boolean isFileStreamType() {
        return tableValuedFunction.getTFileType() == TFileType.FILE_STREAM;
    }

    @Override
    public Map<String, String> getLocationProperties() {
        return tableValuedFunction.getBackendConnectProperties();
    }

    @Override
    public void createScanRangeLocations() throws UserException {
        super.createScanRangeLocations();
        if (tableValuedFunction.isLanceFormat()) {
            // lance-c opens the dataset itself and needs the options in Lance's own vocabulary.
            // Set at ScanNode level so credentials are not serialized once per fragment split.
            Map<String, String> lanceStorageOptions = LanceStorageOptions.fromDorisStorageProperties(
                    tableValuedFunction.getFilePath(),
                    Collections.singletonList(tableValuedFunction.getStorageProperties()));
            if (!lanceStorageOptions.isEmpty()) {
                params.setLanceScanParams(
                        new TLanceScanParams().setLanceStorageOptions(lanceStorageOptions));
            }
        }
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
        if (tableValuedFunction.isLanceFormat()) {
            return getLanceSplits();
        }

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

        for (TBrokerFileStatus fileStatus : fileStatuses) {
            try {
                splits.addAll(fileSplitter.splitFile(
                        LocationPath.of(fileStatus.getPath()),
                        targetFileSplitSize,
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
            if (format == TFileFormatType.FORMAT_TEXT
                    && hasSelfOverlappingDelimiter(attributes.getTextParams().getLineDelimiter())) {
                // Neither Hive text scanner replays greedy delimiter matches before a split.
                // A fixed lookbehind can restart in a different delimiter phase and change records.
                return false;
            }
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

    private static boolean hasSelfOverlappingDelimiter(String delimiter) {
        if (delimiter == null || delimiter.length() < 2) {
            return false;
        }
        // Match the UTF-8 bytes sent to BE, including encoded and multibyte delimiters.
        byte[] delimiterBytes = delimiter.getBytes(StandardCharsets.UTF_8);
        int[] prefixLengths = new int[delimiterBytes.length];
        int matched = 0;
        for (int index = 1; index < delimiterBytes.length; index++) {
            while (matched > 0 && delimiterBytes[index] != delimiterBytes[matched]) {
                matched = prefixLengths[matched - 1];
            }
            if (delimiterBytes[index] == delimiterBytes[matched]) {
                matched++;
            }
            prefixLengths[index] = matched;
        }
        return prefixLengths[delimiterBytes.length - 1] > 0;
    }

    private List<Split> getLanceSplits() throws UserException {
        if (!sessionVariable.enableFileScannerV2) {
            throw new UserException("Lance TVF requires enable_file_scanner_v2=true");
        }
        if (tableValuedFunction.getTFileType() == TFileType.FILE_LOCAL) {
            // A local dataset is visible to its selected BE, not to FE. Keep exactly one
            // whole-dataset split; BE resolves version zero to latest when it opens the dataset.
            return Collections.singletonList(
                    LanceSplit.scanLatestDataset(tableValuedFunction.getFilePath()));
        }

        long version = tableValuedFunction.getLanceDatasetVersion();
        if (version <= 0) {
            throw new UserException(
                    "S3 Lance TVF metadata was not initialized with a fixed dataset version");
        }
        return LanceSplitBuilder.buildFragmentSplits(tableValuedFunction.getFilePath(), version,
                tableValuedFunction.getLanceFragments(), 1);
    }

    private long determineTargetFileSplitSize(List<TBrokerFileStatus> fileStatuses) throws UserException {
        long fallbackSize;
        if (sessionVariable.getFileSplitSize() > 0) {
            fallbackSize = sessionVariable.getFileSplitSize();
        } else {
            long totalFileSize = 0;
            boolean exceedInitialThreshold = false;
            for (TBrokerFileStatus fileStatus : fileStatuses) {
                totalFileSize += fileStatus.getSize();
                if (!exceedInitialThreshold
                        && totalFileSize
                                >= sessionVariable.getMaxSplitSize() * sessionVariable.getMaxInitialSplitNum()) {
                    exceedInitialThreshold = true;
                }
            }
            fallbackSize = exceedInitialThreshold
                    ? sessionVariable.getMaxSplitSize() : sessionVariable.getMaxInitialSplitSize();
            fallbackSize = applyMaxFileSplitNumLimit(fallbackSize, totalFileSize);
        }
        return selectFeSplitSizeForBe(
                fallbackSize, getFileFormatType(), !isTableLevelCountStarPushdown());
    }

    @Override
    protected void setScanParams(TFileRangeDesc rangeDesc, Split split) {
        if (tableValuedFunction.isLanceFormat()) {
            if (!(split instanceof LanceSplit)) {
                throw new IllegalArgumentException("Expected LanceSplit but got " + split.getClass().getName());
            }
            LanceSplit lanceSplit = (LanceSplit) split;
            TLanceFileDesc lanceParams = new TLanceFileDesc();
            lanceParams.setDatasetUri(lanceSplit.getDatasetUri());
            lanceParams.setVersion(lanceSplit.getVersion());
            if (lanceSplit.hasFragmentIds()) {
                lanceParams.setFragmentIds(lanceSplit.getFragmentIds());
            }

            TTableFormatFileDesc tableFormatFileDesc = new TTableFormatFileDesc();
            tableFormatFileDesc.setTableFormatType(TableFormatType.LANCE.value());
            tableFormatFileDesc.setLanceParams(lanceParams);
            rangeDesc.setTableFormatParams(tableFormatFileDesc);
            return;
        }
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
