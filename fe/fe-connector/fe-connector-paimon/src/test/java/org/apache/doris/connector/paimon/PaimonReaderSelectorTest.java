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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;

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
        List<DataSplit> splits = Arrays.asList(raw, logical, external);
        PaimonReaderSelector readers = readers(enabledSession(), handle, table, splits);
        Assertions.assertEquals(PaimonReaderSelector.Reader.NATIVE, readers.select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST, readers.select(logical, logical.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers.select(external, external.convertToRawFiles()));
        IndexedSplit indexed = new IndexedSplit(raw, Collections.singletonList(new Range(0, 0)), null);
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST, readers.select(indexed, raw));
        PaimonReaderSelector disabled = readers(session(false, true), handle, table, splits);
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, disabled.select(indexed, raw));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, disabled.select(logical, logical.convertToRawFiles()));
    }

    @Test
    public void sessionForceJniOverridesNativeAndRust() throws Exception {
        FileStoreTable table = table(fileLocation("session-force"), Collections.emptyMap(), DataTypes.INT());
        PaimonTableHandle handle = new PaimonTableHandle("db", "routing", Collections.emptyList(),
                Collections.emptyList());
        DataFileMeta file = file("data.parquet", table.schema().id(), null);
        DataSplit raw = split(file);
        DataSplit logical = split(false, false, file);
        PaimonReaderSelector forced = readers(session(true, true, true), handle, table, Arrays.asList(raw, logical));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(logical, logical.convertToRawFiles()));
    }

    @Test
    public void systemTableForceDisablesOnlyNative() throws Exception {
        FileStoreTable table = table(fileLocation("system-force"), Collections.emptyMap(), DataTypes.INT());
        DataSplit raw = split(file("data.parquet", table.schema().id(), null));
        List<DataSplit> splits = Collections.singletonList(raw);
        PaimonTableHandle audit = PaimonTableHandle.forSystemTable("db", "t", "audit_log", true);
        audit.setSystemTableSource(table);
        PaimonTableHandle binlog = PaimonTableHandle.forSystemTable("db", "t", "binlog", true);
        Assertions.assertEquals(PaimonReaderSelector.Reader.RUST,
                readers(enabledSession(), audit, table, splits).select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers(enabledSession(), binlog, table, splits).select(raw, raw.convertToRawFiles()));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI,
                readers(session(true, true, true), audit, table, splits).select(raw, raw.convertToRawFiles()));
    }

    @Test
    public void forceJniAlsoAppliesToVariantProjection() throws Exception {
        LocalFileIO fileIO = LocalFileIO.create();
        Path location = new Path(fileLocation("variant-force"));
        new FileSystemSchemaManager(fileIO, location).createTable(Schema.newBuilder()
                .column("v", new org.apache.paimon.types.VariantType()).option("file.format", "parquet").build());
        FileStoreTable table = FileStoreTableFactory.create(fileIO, location);
        PaimonTableHandle handle = new PaimonTableHandle("db", "t", Collections.emptyList(), Collections.emptyList());
        DataSplit raw = split(file("data.parquet", table.schema().id(), null));
        PaimonReaderSelector normal = readers(enabledSession(), handle, table, Collections.singletonList(raw));
        Assertions.assertEquals(PaimonReaderSelector.Reader.NATIVE, normal.select(raw, raw.convertToRawFiles()));
        PaimonReaderSelector forced = readers(session(true, true, true), handle, table, Collections.singletonList(raw));
        Assertions.assertEquals(PaimonReaderSelector.Reader.JNI, forced.select(raw, raw.convertToRawFiles()));
    }

    static PaimonReaderSelector readers(ConnectorSession session, PaimonTableHandle handle,
            FileStoreTable table, List<DataSplit> splits) {
        ConnectorScanRequest request = ConnectorScanRequest.builder(handle,
                Collections.singletonList(new PaimonColumnHandle("v", 0)))
                .backendCapabilities(Collections.singleton(PaimonRustReadChecks.BACKEND_CAPABILITY)).build();
        PaimonScanTableResolver tables = new PaimonScanTableResolver(PaimonCatalogProperties.of(new HashMap<>()),
                new RecordingPaimonCatalogOps(), null, new PaimonSchemaAtMemo(PaimonSchemaAtMemo.DEFAULT_MAX_SIZE));
        return new PaimonNormalScanPlanner(tables, null, session, request, table, false).readerSelector(splits);
    }
}
