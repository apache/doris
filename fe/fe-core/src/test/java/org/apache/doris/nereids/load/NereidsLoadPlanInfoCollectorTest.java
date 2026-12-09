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

package org.apache.doris.nereids.load;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.datasource.property.fileformat.AvroFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.CsvFileFormatProperties;
import org.apache.doris.datasource.property.fileformat.FileFormatProperties;
import org.apache.doris.datasource.property.fileformat.ParquetFileFormatProperties;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TUniqueId;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class NereidsLoadPlanInfoCollectorTest {
    @Test
    public void avroLoadPreservesPhysicalInstantsBeforeVarcharSourceConversion() throws Exception {
        for (FileFormatProperties properties : List.of(new AvroFileFormatProperties(),
                new ParquetFileFormatProperties(), new CsvFileFormatProperties("csv"))) {
            NereidsBrokerFileGroup group = Mockito.mock(NereidsBrokerFileGroup.class);
            Mockito.when(group.getFileFormatProperties()).thenReturn(properties);
            NereidsFileGroupInfo groupInfo = Mockito.mock(NereidsFileGroupInfo.class);
            Mockito.when(groupInfo.getFileGroup()).thenReturn(group);
            Mockito.when(groupInfo.getFileType()).thenReturn(TFileType.FILE_LOCAL);
            Mockito.when(groupInfo.getBrokerDesc()).thenReturn(BrokerDesc.createForStreamLoad());
            NereidsLoadPlanInfoCollector.LoadPlanInfo info = new NereidsLoadPlanInfoCollector.LoadPlanInfo();
            Map<String, Object> fields = Map.of(
                    "srcTupleId", new TupleId(1), "srcSlotIds", List.of(new SlotId(0)),
                    "destTuple", new TupleDescriptor(new TupleId(2)),
                    "destSlotIdToExprMap", Collections.emptyMap(),
                    "srcSlotIdToDefaultValueMap", Collections.emptyMap(),
                    "destSlotIdToSrcSlotIdWithoutTrans", Collections.emptyMap());
            for (Map.Entry<String, Object> entry : fields.entrySet()) {
                Field field = info.getClass().getDeclaredField(entry.getKey());
                field.setAccessible(true);
                field.set(info, entry.getValue());
            }
            TFileScanRangeParams params = info.toFileScanRangeParams(new TUniqueId(1, 2), groupInfo);
            // NereidsFileGroupInfo sets format_type later; the collector must use resolved properties.
            Assertions.assertFalse(params.isSetFormatType());
            Assertions.assertEquals(properties.getFileFormatType() == TFileFormatType.FORMAT_AVRO,
                    params.isSetEnableMappingTimestampTz() && params.isEnableMappingTimestampTz());
            Assertions.assertTrue(params.getFileAttributes().isReadByColumnDef());
        }
    }
}
