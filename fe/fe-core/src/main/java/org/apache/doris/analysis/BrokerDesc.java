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

package org.apache.doris.analysis;

import org.apache.doris.analysis.StorageBackend.StorageType;
import org.apache.doris.catalog.HdfsResource;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.common.io.Text;
import org.apache.doris.common.io.Writable;
import org.apache.doris.datasource.storage.StorageAdapter;
import org.apache.doris.datasource.storage.StorageTypeId;
import org.apache.doris.filesystem.properties.StorageKind;
import org.apache.doris.foundation.property.StoragePropertiesException;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TFileType;

import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.net.URI;
import java.util.Map;

// Broker descriptor
//
// Broker example:
// WITH BROKER "broker0"
// (
//   "username" = "user0",
//   "password" = "password0"
// )
public class BrokerDesc extends StorageDesc implements Writable {

    // just for multi load
    public static final String MULTI_LOAD_BROKER = "__DORIS_MULTI_LOAD_BROKER__";
    public static final String MULTI_LOAD_BROKER_BACKEND_KEY = "__DORIS_MULTI_LOAD_BROKER_BACKEND__";
    private static final String LOCAL_EXPORT_ERROR = "Exporting results to local disk is not supported";

    @Deprecated
    @SerializedName("cts3")
    private boolean convertedToS3 = false;

    // Older FEs eagerly bind the legacy property map during replay. SQL HA fields can be
    // incomplete without site XML, so keep the entire input together for lazy binding.
    @SerializedName("exportHadoopProperties")
    private Map<String, String> exportHadoopProperties;

    // Only used for recovery
    private BrokerDesc() {
        this.properties = Maps.newHashMap();
        this.storageType = StorageBackend.StorageType.BROKER;
    }

    // for empty broker desc
    public BrokerDesc(String name) {
        this.name = name;
        this.properties = Maps.newHashMap();
        this.storageType = StorageType.LOCAL;
    }

    public BrokerDesc(String name, Map<String, String> properties) {
        this(name, properties, null);
    }

    public BrokerDesc(String name, Map<String, String> properties, String exportPath) {
        this(name, properties, exportPath, null);
    }

    BrokerDesc(String name, Map<String, String> properties, String exportPath, StorageAdapter exportStorage) {
        this.name = name;
        this.properties = Maps.newHashMap();
        if (properties != null) {
            this.properties.putAll(properties);
        }
        // Assume the storage type is BROKER by default
        // If it's a multi-load broker, override the storage type to LOCAL
        if (isMultiLoadBroker()) {
            this.storageType = StorageBackend.StorageType.LOCAL;
        } else {
            this.storageType = StorageBackend.StorageType.BROKER;
        }

        // Try to determine the actual storage type from properties if available
        if (MapUtils.isNotEmpty(this.properties)) {
            try {
                // Bind the primary storage adapter from the given configuration
                this.storageAdapter = exportStorage == null ? StorageAdapter.of(this.properties, exportPath)
                        : exportStorage.rebindForExport(this.properties, exportPath);
                // OSS-HDFS has a distinct provider identity but uses the Hadoop writer for OUTFILE.
                this.storageType = exportPath != null && storageAdapter.getType() == StorageTypeId.OSS_HDFS
                        ? StorageType.HDFS : StorageType.valueOfIgnoreCase(storageAdapter.getStorageName());
            } catch (StoragePropertiesException e) {
                // Currently ignored: these properties might be broker-specific.
                // Just keep the storage type as BROKER, and bind a broker adapter
                this.storageAdapter = StorageAdapter.ofBroker(name, this.properties);
                this.storageType = StorageBackend.StorageType.BROKER;
            }
        }
        //only storage type is broker
        if (StringUtils.isBlank(this.name) && (this.getStorageType() != StorageType.BROKER)) {
            this.name = this.storageType().name();
        }
    }

    public BrokerDesc(String name, StorageBackend.StorageType storageType, Map<String, String> properties) {
        this(name, storageType, properties, null);
    }

    public BrokerDesc(String name, StorageType storageType, Map<String, String> properties, String exportPath) {
        this.name = name;
        this.properties = Maps.newHashMap();
        this.storageType = storageType;
        if (properties != null) {
            this.properties.putAll(properties);
        }
        if (StorageType.BROKER.equals(storageType)) {
            this.storageAdapter = StorageAdapter.ofBroker(name, properties);
            return;
        }
        if (MapUtils.isNotEmpty(this.properties) && StorageType.REFACTOR_STORAGE_TYPES.contains(storageType)) {
            this.storageAdapter = StorageAdapter.of(properties, exportPath, storageType == StorageType.S3);
            if (exportPath != null && storageAdapter.getSpiProperties().kind() == StorageKind.HDFS_COMPATIBLE) {
                if ("JFS".equals(storageAdapter.getSpiProperties().providerName())) {
                    this.properties.keySet().removeIf("uri"::equalsIgnoreCase);
                    this.properties.put("uri", storageAdapter.getBackendConfigProperties().get("fs.defaultFS"));
                }
                if (properties.containsKey("hadoop.config.resources")
                        || properties.containsKey("oss.hdfs.hadoop.config.resources")) {
                    exportHadoopProperties = this.properties;
                    // Old readers skip binding an empty non-broker map, even on an OSS-HDFS-only FE.
                    this.properties = Maps.newHashMap();
                }
            }
        }

    }

    /** Only a live XML-backed EXPORT has a site snapshot. It is never serialized. */
    public StorageAdapter getExportStorageSnapshot() {
        return exportHadoopProperties == null ? null : storageAdapter;
    }

    @Override
    public Map<String, String> getProperties() {
        return exportHadoopProperties == null ? super.getProperties() : exportHadoopProperties;
    }

    public String getFileLocation(String location) throws UserException {
        StorageAdapter adapter = getStorageAdapter();
        return adapter != null ? adapter.validateAndNormalizeUri(location) : location;
    }

    /**
     * Normalize EXPORT and OUTFILE destinations for the BE writer.
     */
    public String getFileLocationForExport(String location) throws UserException {
        StorageType type = getStorageType();
        if (type == StorageType.LOCAL) {
            throw new AnalysisException(LOCAL_EXPORT_ERROR);
        }
        checkExportDestinationPath(location);
        StorageAdapter adapter = getStorageAdapter();
        // Legacy WITH S3 descriptors can bind to the OSS-HDFS writer.
        boolean hadoopWriter = adapter != null && adapter.getSpiProperties().kind() == StorageKind.HDFS_COMPATIBLE;
        // Direct Hadoop writes derive the filesystem from the URI. Hadoop resolves the scheme.
        if (hadoopWriter || type == StorageType.HDFS || type == StorageType.JFS) {
            URI uri = URI.create(location);
            if (uri.getScheme() == null || uri.isOpaque()) {
                throw new AnalysisException("HDFS export destinations require a remote Hadoop filesystem URI");
            }
        }
        // EXPORT forwards the XML reference to OUTFILE. Resolve an XML-only HA authority before
        // OUTFILE extracts fs.defaultFS from the destination.
        if (type == StorageType.HDFS && location.startsWith("hdfs:///")
                && getBackendConfigProperties().containsKey(HdfsResource.DSF_NAMESERVICES)) {
            location = getFileLocation(location);
        }
        if (hadoopWriter) {
            return adapter.resolveHadoopExportPath(location);
        }
        // BE parses HTTP(S) paths as path-style, while FE defaults to virtual-hosted parsing.
        // Preserve the path spelling expected by each writer.
        if (type == StorageType.S3
                && !StringUtils.startsWithIgnoreCase(location, "http://")
                && !StringUtils.startsWithIgnoreCase(location, "https://")) {
            return getFileLocation(location);
        }
        return location;
    }

    static void checkExportDestinationPath(String location) throws AnalysisException {
        if (StringUtils.startsWithIgnoreCase(location, "file:")) {
            throw new AnalysisException(LOCAL_EXPORT_ERROR);
        }
    }

    /** List files with the same typed binding the TVF used for its scan parameters. */
    public static BrokerDesc forHdfsTvf(StorageAdapter adapter) {
        BrokerDesc desc = new BrokerDesc("HdfsTvfBroker", StorageType.HDFS, null);
        desc.properties.putAll(adapter.getOrigProps());
        desc.storageAdapter = adapter;
        return desc;
    }

    public static BrokerDesc createForStreamLoad() {
        return new BrokerDesc("", StorageType.STREAM, null);
    }

    public boolean isMultiLoadBroker() {
        return StringUtils.isNotBlank(this.name) && this.name.equalsIgnoreCase(MULTI_LOAD_BROKER);
    }

    public TFileType getFileType() {
        switch (storageType) {
            case LOCAL:
                return TFileType.FILE_LOCAL;
            case S3:
                return TFileType.FILE_S3;
            case HDFS:
            case JFS:
                return TFileType.FILE_HDFS;
            case STREAM:
                return TFileType.FILE_STREAM;
            case BROKER:
            case OFS:
            default:
                return TFileType.FILE_BROKER;
        }
    }

    public StorageBackend.StorageType storageType() {
        return storageType;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        String json = GsonUtils.GSON.toJson(this);
        Text.writeString(out, json);
    }

    public static BrokerDesc read(DataInput in) throws IOException {
        return GsonUtils.GSON.fromJson(Text.readString(in), BrokerDesc.class);
    }
}
