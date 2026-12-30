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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.ConnectorSession;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

abstract class PaimonReaderTestBase {
    @TempDir
    java.nio.file.Path tempDir;

    String fileLocation(String name) throws Exception {
        java.nio.file.Path path = Files.createDirectories(tempDir.resolve(name));
        return path.toUri().toString();
    }

    static FileStoreTable table(String location, Map<String, String> options, DataType valueType) {
        List<DataField> fields = Collections.singletonList(new DataField(0, "v", valueType));
        TableSchema schema = new TableSchema(0, fields, 0, Collections.emptyList(),
                Collections.emptyList(), options, null);
        return FileStoreTableFactory.create(LocalFileIO.create(), new Path(location), schema,
                CatalogEnvironment.empty());
    }

    static DataFileMeta file(String name, long schemaId, String externalPath) {
        return DataFileMeta.forAppend(name, 1024, 1, SimpleStats.EMPTY_STATS,
                1, 1, schemaId, Collections.emptyList(), null, FileSource.APPEND,
                Collections.emptyList(), externalPath, null, Collections.emptyList());
    }

    static DataSplit split(DataFileMeta... files) {
        return split(false, files);
    }

    static DataSplit split(boolean streaming, DataFileMeta... files) {
        return split(streaming, true, files);
    }

    static DataSplit split(boolean streaming, boolean rawConvertible, DataFileMeta... files) {
        return DataSplit.builder()
                .withSnapshot(1)
                .withPartition(BinaryRow.EMPTY_ROW)
                .withBucket(0)
                .withBucketPath("bucket-0")
                .withDataFiles(Arrays.asList(files))
                .isStreaming(streaming)
                .rawConvertible(rawConvertible)
                .build();
    }

    static ConnectorSession enabledSession() {
        return session(true, true);
    }

    static ConnectorSession session(boolean rustReader, boolean fileScannerV2) {
        return session(rustReader, fileScannerV2, false);
    }

    static ConnectorSession session(boolean rustReader, boolean fileScannerV2, boolean forceJniScanner) {
        Map<String, String> properties = new HashMap<>();
        properties.put("enable_paimon_rust_reader", Boolean.toString(rustReader));
        properties.put("enable_file_scanner_v2", Boolean.toString(fileScannerV2));
        properties.put("force_jni_scanner", Boolean.toString(forceJniScanner));
        return new ConnectorSession() {
            @Override
            public String getQueryId() {
                return "query";
            }

            @Override
            public String getUser() {
                return "user";
            }

            @Override
            public String getTimeZone() {
                return "UTC";
            }

            @Override
            public String getLocale() {
                return "en_US";
            }

            @Override
            public long getCatalogId() {
                return 1;
            }

            @Override
            public String getCatalogName() {
                return "catalog";
            }

            @Override
            public <T> T getProperty(String name, Class<T> type) {
                return null;
            }

            @Override
            public Map<String, String> getCatalogProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> getSessionProperties() {
                return properties;
            }
        };
    }
}
