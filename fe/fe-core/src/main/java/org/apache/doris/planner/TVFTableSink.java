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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.ColumnToThrift;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.Util;
import org.apache.doris.datasource.property.fileformat.CsvFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.FileFormatProperties;
import org.apache.doris.datasource.property.fileformat.OrcFileFormatProperties;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.datasource.storage.StorageTypeId;
import org.apache.doris.filesystem.Location;
import org.apache.doris.filesystem.properties.HadoopClientOptions;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.thrift.TColumn;
import org.apache.doris.thrift.TDataSink;
import org.apache.doris.thrift.TDataSinkType;
import org.apache.doris.thrift.TExplainLevel;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TTVFTableSink;
import org.apache.doris.thrift.TTVFWriterType;

import com.google.common.collect.Maps;
import org.apache.commons.lang3.StringUtils;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/**
 * TVFTableSink is used for INSERT INTO tvf_name(properties) SELECT ...
 * It writes query results to files via TVF (local/s3/hdfs).
 *
 * Property parsing reuses the same StorageProperties and FileFormatProperties
 * infrastructure as the read-side TVF (SELECT * FROM s3/hdfs/local(...)).
 */
public class TVFTableSink extends DataSink {
    // Upper bound on the zero-padding width for the per-file index in output file names
    // (the "file_name_padding" property). _file_idx on the BE is a 32-bit int, so 10 digits
    // covers its full range.
    private static final int MAX_FILE_NAME_PADDING = 10;
    private static final Pattern HIERARCHICAL_SCHEME = Pattern.compile("[a-zA-Z][a-zA-Z0-9+.-]*:/");

    private final PlanNodeId exchNodeId;
    private final String tvfName;
    private final Map<String, String> properties;
    private final List<Column> cols;
    private TDataSink tDataSink;

    public TVFTableSink(PlanNodeId exchNodeId, String tvfName, Map<String, String> properties, List<Column> cols) {
        this.exchNodeId = exchNodeId;
        this.tvfName = tvfName;
        this.properties = properties;
        this.cols = cols;
    }

    public String getTvfName() {
        return tvfName;
    }

    /**
     * Returns the backend_id specified in properties, or -1 if not set.
     * For local TVF, this indicates the specific BE node where data should be written.
     */
    public long getBackendId() {
        String backendIdStr = properties.get("backend_id");
        if (backendIdStr != null) {
            return Long.parseLong(backendIdStr);
        }
        return -1;
    }

    public void bindDataSink() throws AnalysisException {
        TTVFTableSink tSink = new TTVFTableSink();
        tSink.setTvfName(tvfName);

        // --- 1. Parse file format properties (reuse read-side FileFormatProperties) ---
        // Make a mutable copy; FileFormatProperties.analyzeFileFormatProperties removes consumed keys.
        Map<String, String> propsCopy = Maps.newTreeMap(String.CASE_INSENSITIVE_ORDER);
        propsCopy.putAll(properties);

        String formatStr = propsCopy.getOrDefault("format", "csv").toLowerCase();
        propsCopy.remove("format");

        // Also consume "compression_type" as alias for "compress_type" (write-side convention)
        if (propsCopy.containsKey("compression_type") && !propsCopy.containsKey("compress_type")) {
            propsCopy.put("compress_type", propsCopy.remove("compression_type"));
        }

        FileFormatProperties fileFormatProps = FileFormatProperties.createFileFormatProperties(formatStr);
        fileFormatProps.analyzeFileFormatProperties(propsCopy, true);

        TFileFormatType formatType = fileFormatProps.getFileFormatType();
        if (!Util.isCsvFormat(formatType) && formatType != TFileFormatType.FORMAT_PARQUET
                && formatType != TFileFormatType.FORMAT_ORC) {
            throw new AnalysisException("Unsupported format: " + formatType.name());
        }
        tSink.setFileFormat(formatType);

        // Set file type based on TVF name
        TFileType fileType = getFileType(tvfName);
        tSink.setFileType(fileType);

        // --- 2. Parse storage/connection properties (reuse read-side storage adapter) ---
        String filePath = properties.get("file_path");
        Map<String, String> backendConnectProps;
        if (tvfName.equals("local")) {
            // Local TVF: pass properties as-is (same as the local backend config map)
            backendConnectProps = new java.util.HashMap<>(propsCopy);
        } else {
            // S3/HDFS: use the storage adapter to normalize connection property keys
            // (e.g. "s3.endpoint" -> "AWS_ENDPOINT", "hadoop.username" -> hadoop config)
            try {
                propsCopy.remove("file_path");
                StorageAdapter storageAdapter = bindRemoteStorage(tvfName, propsCopy, filePath);
                backendConnectProps = storageAdapter.getBackendConfigProperties();
                if (fileType == TFileType.FILE_HDFS) {
                    filePath = normalizeSinkPath(storageAdapter, filePath, backendConnectProps);
                    // OSS-HDFS expands the bucket authority. The native writer strips this exact prefix.
                    if (storageAdapter.getType() == StorageTypeId.OSS_HDFS) {
                        backendConnectProps.put("fs.defaultFS", ossHdfsRoot(filePath));
                    }
                }
            } catch (Exception e) {
                throw new AnalysisException("Failed to parse storage properties: " + e.getMessage(), e);
            }
        }

        tSink.setFilePath(filePath);

        // Set normalized properties for BE
        tSink.setProperties(backendConnectProps);

        // Set columns
        List<TColumn> tColumns = new ArrayList<>();
        for (Column col : cols) {
            tColumns.add(ColumnToThrift.toThrift(col));
        }
        tSink.setColumns(tColumns);

        // --- 3. Set format-specific sink options ---
        if (fileFormatProps instanceof CsvFileFormatProperties) {
            CsvFileFormatProperties csvProps = (CsvFileFormatProperties) fileFormatProps;
            csvProps.checkSupportedCompressionType(true);
            tSink.setColumnSeparator(csvProps.getColumnSeparator());
            tSink.setLineDelimiter(csvProps.getLineDelimiter());
            tSink.setCompressionType(csvProps.getCompressionType());
        } else if (fileFormatProps instanceof OrcFileFormatProperties) {
            tSink.setCompressionType(((OrcFileFormatProperties) fileFormatProps).getOrcCompressionType());
        }
        // Parquet compression is handled by BE via parquet writer options

        // --- 4. Set sink-specific options ---
        // Max file size
        String maxFileSizeStr = properties.get("max_file_size");
        if (maxFileSizeStr != null) {
            tSink.setMaxFileSizeBytes(Long.parseLong(maxFileSizeStr));
        }

        // Zero-pad the per-file index in output file names so they sort lexicographically.
        String fileNamePaddingStr = properties.get("file_name_padding");
        if (fileNamePaddingStr != null) {
            int fileNamePadding;
            try {
                fileNamePadding = Integer.parseInt(fileNamePaddingStr);
            } catch (NumberFormatException e) {
                throw new AnalysisException("file_name_padding must be an integer. Given: " + fileNamePaddingStr);
            }
            if (fileNamePadding < 0 || fileNamePadding > MAX_FILE_NAME_PADDING) {
                throw new AnalysisException("file_name_padding must be between 0 and "
                        + MAX_FILE_NAME_PADDING + ". Given: " + fileNamePadding);
            }
            tSink.setFileNamePadding(fileNamePadding);
        }

        // Delete existing files is handled by FE (InsertIntoTVFCommand), always tell BE not to delete
        tSink.setDeleteExistingFiles(false);

        // Backend id for local TVF
        String backendIdStr = properties.get("backend_id");
        if (backendIdStr != null) {
            tSink.setBackendId(Long.parseLong(backendIdStr));
        }

        // Set hadoop config for hdfs/s3 (BE uses this for file writer creation)
        if (!tvfName.equals("local")) {
            tSink.setHadoopConfig(backendConnectProps);
        }

        // Set writer_type: JNI if writer_class is specified, otherwise NATIVE
        String writerClass = properties.get("writer_class");
        if (writerClass != null) {
            tSink.setWriterType(TTVFWriterType.JNI);
            tSink.setWriterClass(writerClass);
        } else {
            tSink.setWriterType(TTVFWriterType.NATIVE);
        }

        tDataSink = new TDataSink(TDataSinkType.TVF_TABLE_SINK);
        tDataSink.setTvfTableSink(tSink);
    }

    public static StorageAdapter bindRemoteStorage(String tvfName, Map<String, String> properties, String filePath) {
        if ("hdfs".equals(tvfName)) {
            if (HadoopClientOptions.isRemoteHadoopUri(filePath)) {
                properties.put("uri", filePath);
            }
            HadoopClientOptions.bindViewFsRoot(properties, List.of(filePath));
        }
        StorageAdapter adapter = StorageAdapter.of(properties);
        adapter.checkStorageKind("hdfs".equals(tvfName) ? StorageKind.HDFS_COMPATIBLE : StorageKind.OBJECT_STORAGE);
        return adapter;
    }

    /** Resolve unqualified paths against the bound provider before both cleanup and writing. */
    public static String normalizeSinkPath(StorageAdapter adapter, String filePath) {
        String location = normalizeSinkPath(adapter, filePath, adapter.getBackendConfigProperties());
        if (!StringUtils.startsWithIgnoreCase(location, "viewfs://")) {
            return location;
        }
        // The writer consumes a URI, while cleanup uses Hadoop Path(String) with a literal
        // authority. If the decoded name contains '/', let Hadoop qualify the absolute path
        // with the bound default URI instead of treating part of the name as a directory.
        URI root = HadoopClientOptions.fileSystemRoot(location);
        if (root.getRawAuthority() == null || root.getRawAuthority().equals(root.getAuthority())) {
            return location;
        }
        String path = location.substring(root.toString().length());
        return root.getAuthority().contains("/") ? path : root.getScheme() + "://" + root.getAuthority() + path;
    }

    private static String normalizeSinkPath(StorageAdapter adapter, String filePath,
            Map<String, String> backendConnectProps) {
        // Match scheme:/ and scheme:// without parsing the filename. A relative directory can
        // contain a literal colon, as in snapshot:2026-12-18/out_.
        if (adapter.getSpiProperties().kind() == StorageKind.HDFS_COMPATIBLE
                && StringUtils.isNotBlank(filePath) && !HIERARCHICAL_SCHEME.matcher(filePath).lookingAt()) {
            String defaultFs = backendConnectProps.get("fs.defaultFS");
            // The native writer strips the root before Hadoop parses the remaining path.
            // A leading // would turn the first directory into an authority.
            if (StringUtils.isNotBlank(defaultFs) && filePath.startsWith("//")) {
                filePath = "/" + StringUtils.stripStart(filePath, "/");
            }
            boolean viewFs = StringUtils.startsWithIgnoreCase(defaultFs, "viewfs:/");
            if ((viewFs || StringUtils.startsWithIgnoreCase(defaultFs, "hdfs://"))
                    && adapter.getSpiProperties().getSupportedSchemes().contains(viewFs ? "viewfs" : "hdfs")) {
                URI uri = URI.create(defaultFs);
                // HDFS and ViewFS ignore directories in their default URI. Use the same root
                // for cleanup and both writer configurations. ViewFS also has an unnamed table.
                if ((viewFs || uri.getRawAuthority() != null) && uri.getPath().length() > 1) {
                    defaultFs = HadoopClientOptions.defaultFsFromUri(uri);
                    backendConnectProps.put("fs.defaultFS", defaultFs);
                }
                // Whole-URI encoding would turn the IPv6 brackets into path characters.
                if (StringUtils.startsWithIgnoreCase(defaultFs, "hdfs://[")) {
                    return Location.of(defaultFs).resolve(filePath).uri();
                }
            }
            if (StringUtils.isNotBlank(defaultFs)) {
                filePath = Location.of(defaultFs).resolve(filePath).uri();
            }
        }
        if (adapter.getType() == StorageTypeId.OSS_HDFS) {
            // Only the authority needs endpoint normalization. Hadoop paths can contain literal
            // spaces, percent signs and other characters that a URI parser would reject or reinterpret.
            String root = ossHdfsRoot(filePath);
            return adapter.validateAndNormalizeUri(root) + filePath.substring(root.length());
        }
        return adapter.validateAndNormalizeUri(filePath);
    }

    private static String ossHdfsRoot(String filePath) {
        int pathStart = filePath.indexOf('/', "oss://".length());
        return pathStart < 0 ? filePath : filePath.substring(0, pathStart);
    }

    private TFileType getFileType(String tvfName) throws AnalysisException {
        switch (tvfName.toLowerCase()) {
            case "local":
                return TFileType.FILE_LOCAL;
            case "s3":
                return TFileType.FILE_S3;
            case "hdfs":
                return TFileType.FILE_HDFS;
            default:
                throw new AnalysisException("Unsupported TVF type: " + tvfName);
        }
    }

    @Override
    public String getExplainString(String prefix, TExplainLevel explainLevel) {
        StringBuilder strBuilder = new StringBuilder();
        strBuilder.append(prefix).append("TVF TABLE SINK\n");
        strBuilder.append(prefix).append("  tvfName: ").append(tvfName).append("\n");
        strBuilder.append(prefix).append("  filePath: ").append(properties.get("file_path")).append("\n");
        strBuilder.append(prefix).append("  format: ").append(properties.getOrDefault("format", "csv")).append("\n");
        return strBuilder.toString();
    }

    @Override
    protected TDataSink toThrift() {
        return tDataSink;
    }

    @Override
    public DataPartition getOutputPartition() {
        return null;
    }

    @Override
    public PlanNodeId getExchNodeId() {
        return exchNodeId;
    }
}
