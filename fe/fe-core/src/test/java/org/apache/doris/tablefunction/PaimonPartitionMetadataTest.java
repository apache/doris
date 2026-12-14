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

package org.apache.doris.tablefunction;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.TablePartitionValues;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.datasource.paimon.PaimonMvccSnapshot;
import org.apache.doris.datasource.paimon.PaimonPartitionInfo;
import org.apache.doris.datasource.paimon.PaimonSnapshot;
import org.apache.doris.datasource.paimon.PaimonSnapshotCacheValue;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.thrift.TCell;
import org.apache.doris.thrift.TMetadataTableRequestParams;
import org.apache.doris.thrift.TPartitionValuesMetadataParams;
import org.apache.doris.thrift.TRow;

import org.apache.paimon.partition.Partition;
import org.apache.paimon.table.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

class PaimonPartitionMetadataTest {
    @Test
    void partitionValuesUseTypedSpecAndRequestedColumnOrder() throws Exception {
        PaimonExternalTable table = Mockito.mock(PaimonExternalTable.class);
        Map<String, String> spec = new LinkedHashMap<>();
        spec.put("region", "east/west=1");
        spec.put("bucket_id", "7");
        spec.put("note", null);
        spec.put("marker", TablePartitionValues.HIVE_DEFAULT_PARTITION);
        Partition partition = new Partition(spec, 1L, 100L, 1L, 0L, 1, false);
        PaimonPartitionInfo info = new PaimonPartitionInfo(Collections.emptyMap(),
                Collections.singletonMap("region=east%2Fwest%3D1/bucket_id=7/note=custom/marker=x", partition));
        PaimonMvccSnapshot snapshot = new PaimonMvccSnapshot(new PaimonSnapshotCacheValue(info,
                new PaimonSnapshot(1L, 0L, Mockito.mock(Table.class))));
        Mockito.when(table.getPartitionMetadataSnapshot()).thenReturn(snapshot);
        Mockito.when(table.getPartitionColumns(Optional.of(snapshot))).thenReturn(Arrays.asList(
                new Column("region", Type.STRING), new Column("bucket_id", Type.INT),
                new Column("note", Type.STRING), new Column("marker", Type.STRING)));

        TMetadataTableRequestParams request = new TMetadataTableRequestParams()
                .setPartitionValuesMetadataParams(new TPartitionValuesMetadataParams()
                        .setCatalog("paimon").setDatabase("db").setTable("t"))
                .setColumnsName(Arrays.asList("NOTE", "marker", "bucket_id", "region"));
        List<TRow> rows = MetadataGenerator.partitionValuesForPaimon(table, request);
        Assertions.assertEquals(1, rows.size());
        TRow row = rows.get(0);
        Assertions.assertEquals(new TCell().setIsNull(true), row.getColumnValue().get(0));
        Assertions.assertEquals(TablePartitionValues.HIVE_DEFAULT_PARTITION,
                row.getColumnValue().get(1).getStringVal());
        Assertions.assertEquals(7, row.getColumnValue().get(2).getIntVal());
        Assertions.assertEquals("east/west=1", row.getColumnValue().get(3).getStringVal());
        Assertions.assertThrows(AnalysisException.class, () ->
                MetadataGenerator.partitionValuesForPaimon(table,
                        request.setColumnsName(Collections.singletonList("dropped_col"))));
    }
}
