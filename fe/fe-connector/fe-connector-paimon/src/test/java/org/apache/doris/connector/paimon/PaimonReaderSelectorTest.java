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
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;

import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;

public class PaimonReaderSelectorTest extends PaimonReaderTestBase {
    @Test
    public void ordinarySplitsFallBackFromNativeToRustThenJni() throws Exception {
        FileStoreTable table = table(fileLocation("routing"), Collections.emptyMap(), DataTypes.INT());
        PaimonTableHandle handle = new PaimonTableHandle("db", "routing", Collections.emptyList(),
                Collections.emptyList());
        DataFileMeta file = file("data.parquet", table.schema().id(), null);
        DataSplit raw = split(file);
        DataSplit logical = split(false, false, file);
        DataSplit external = split(false, false, file("external.parquet", table.schema().id(),
                "s3://other/external.parquet"));
        PaimonReaderSelector readers = readers(enabledSession(), handle, table);
        Assertions.assertEquals(PaimonReaderSelector.Reader.NATIVE, readers.select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST, readers.select(logical, logical.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers.select(external, external.convertToRawFiles()));
        IndexedSplit indexed = new IndexedSplit(raw, Collections.singletonList(new Range(0, 0)), null);
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST, readers.select(indexed, raw));
        PaimonReaderSelector disabled = readers(session(false, true), handle, table);
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, disabled.select(indexed, raw));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, disabled.select(logical, logical.convertToRawFiles()));
    }

    @Test
    public void explicitFileToleranceUsesJavaReader() throws Exception {
        PaimonTableHandle handle = new PaimonTableHandle("db", "routing", Collections.emptyList(),
                Collections.emptyList());
        for (String option : new String[] {"scan.ignore-corrupt-files", "scan.ignore-lost-files"}) {
            FileStoreTable table = table(fileLocation(option), Collections.singletonMap(option, "true"),
                    DataTypes.INT());
            PaimonReaderSelector readers = readers(enabledSession(), handle, table);
            for (String name : new String[] {"old.avro", "new.parquet"}) {
                DataSplit raw = split(file(name, table.schema().id(), null));
                Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                        readers.select(raw, raw.convertToRawFiles()), option + " " + name);
            }
        }
    }

    @Test
    public void sessionForceJniOverridesNativeAndRust() throws Exception {
        FileStoreTable table = table(fileLocation("session-force"), Collections.emptyMap(), DataTypes.INT());
        PaimonTableHandle handle = new PaimonTableHandle("db", "routing", Collections.emptyList(),
                Collections.emptyList());
        DataFileMeta file = file("data.parquet", table.schema().id(), null);
        DataSplit raw = split(file);
        DataSplit logical = split(false, false, file);
        PaimonReaderSelector forced = readers(session(true, true, true), handle, table);
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(logical, logical.convertToRawFiles()));
    }

    @Test
    public void systemTableForceDisablesOnlyNative() throws Exception {
        FileStoreTable table = table(fileLocation("system-force"), Collections.emptyMap(), DataTypes.INT());
        DataSplit raw = split(file("data.parquet", table.schema().id(), null));
        PaimonTableHandle audit = PaimonTableHandle.forSystemTable("db", "t", "audit_log", true);
        audit.setSystemTableSource(table);
        PaimonTableHandle binlog = PaimonTableHandle.forSystemTable("db", "t", "binlog", true);
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST,
                readers(enabledSession(), audit, table).select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers(enabledSession(), binlog, table).select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers(session(true, true, true), audit, table).select(raw, raw.convertToRawFiles()));
    }

    @Test
    public void physicalVariantRequiresJniForOrcOnly() throws Exception {
        LocalFileIO fileIO = LocalFileIO.create();
        Path location = new Path(fileLocation("variant-force"));
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("v", new org.apache.paimon.types.VariantType()).option("file.format", "parquet").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
        DataSplit raw = split(file("data.parquet", table.schema().id(), null));
        PaimonReaderSelector normal = readers(enabledSession(), handle, table);
        Assertions.assertEquals(PaimonReaderSelector.Reader.NATIVE, normal.select(raw, raw.convertToRawFiles()));
        DataSplit orc = split(file("data.orc", table.schema().id(), null));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, normal.select(orc, orc.convertToRawFiles()));
        PaimonReaderSelector forced = readers(session(true, true, true), handle, table);
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(raw, raw.convertToRawFiles()));
    }

    @Test
    public void skipVariantSchemaLookupForParquetAndForcedJni() throws Exception {
        // No schema file is persisted. Current-schema Parquet needs no cast history, and forced JNI
        // must skip the native checks even for a historical ORC file.
        FileStoreTable table = table(fileLocation("no-history"), Collections.emptyMap(),
                new org.apache.paimon.types.VariantType());
        PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
        DataSplit parquet = split(file("data.parquet", table.schema().id(), null));
        DataSplit orc = split(file("data.orc", 42, null));
        PaimonReaderSelector normal = readers(enabledSession(), handle, table);
        Assertions.assertEquals(PaimonReaderSelector.Reader.NATIVE,
                normal.select(parquet, parquet.convertToRawFiles()));
        PaimonReaderSelector forced = readers(session(true, true, true), handle, table);
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(orc, orc.convertToRawFiles()));
    }

    static PaimonReaderSelector readers(ConnectorSession session, PaimonTableHandle handle,
            FileStoreTable table) {
        ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                Collections.singletonList(new PaimonColumnHandle("v", 0)))
                .backendCapabilities(Collections.singleton(PaimonRustReadChecks.BACKEND_CAPABILITY)).build();
        PaimonScanTableResolver tables = new PaimonScanTableResolver(PaimonCatalogProperties.of(new HashMap<>()),
                new RecordingPaimonCatalogOps(), null, new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE));
        return new PaimonNormalScanPlanner(tables, null, session, request, table, false).readerSelector();
    }
}
