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

package org.apache.doris.thrift;

import org.apache.thrift.TFieldRequirementType;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.protocol.TField;
import org.apache.thrift.protocol.TProtocol;
import org.apache.thrift.protocol.TStruct;
import org.apache.thrift.protocol.TType;
import org.apache.thrift.transport.TMemoryBuffer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class FetchSplitBatchRequestTest {
    @Test
    void incarnationIsOptionalAndDoesNotReuseTheReleaseCloseSourceField() throws Exception {
        Assertions.assertEquals(4, TFetchSplitBatchRequest._Fields.FE_PROCESS_UUID.getThriftFieldId());
        Assertions.assertEquals(TFieldRequirementType.OPTIONAL,
                TFetchSplitBatchRequest.metaDataMap.get(TFetchSplitBatchRequest._Fields.FE_PROCESS_UUID)
                        .requirementType);
        for (boolean setUuid : new boolean[] {false, true}) {
            TMemoryBuffer buffer = new TMemoryBuffer(128);
            TProtocol protocol = new TBinaryProtocol(buffer);
            protocol.writeStructBegin(new TStruct("TFetchSplitBatchRequest"));
            protocol.writeFieldBegin(new TField("split_source_id", TType.I64, (short) 1));
            protocol.writeI64(7);
            protocol.writeFieldEnd();
            protocol.writeFieldBegin(new TField("max_num_splits", TType.I32, (short) 2));
            protocol.writeI32(3);
            protocol.writeFieldEnd();
            // branch-4.2 already uses field3 for a boolean; it must remain an unknown field here.
            protocol.writeFieldBegin(new TField("close_source", TType.BOOL, (short) 3));
            protocol.writeBool(true);
            protocol.writeFieldEnd();
            if (setUuid) {
                protocol.writeFieldBegin(new TField("fe_process_uuid", TType.I64, (short) 4));
                protocol.writeI64(100);
                protocol.writeFieldEnd();
            }
            protocol.writeFieldStop();
            protocol.writeStructEnd();
            TFetchSplitBatchRequest decoded = new TFetchSplitBatchRequest();
            decoded.read(protocol);
            Assertions.assertEquals(7, decoded.getSplitSourceId());
            Assertions.assertEquals(3, decoded.getMaxNumSplits());
            Assertions.assertEquals(setUuid, decoded.isSetFeProcessUuid());
            Assertions.assertEquals(setUuid ? 100 : 0, decoded.getFeProcessUuid());
        }
    }
}
