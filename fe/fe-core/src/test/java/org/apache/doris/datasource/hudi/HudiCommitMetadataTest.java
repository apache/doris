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

package org.apache.doris.datasource.hudi;

import org.apache.hudi.avro.model.HoodieCommitMetadata;
import org.apache.hudi.avro.model.HoodieWriteStat;
import org.apache.hudi.common.table.timeline.TimelineMetadataUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Collections;

public class HudiCommitMetadataTest {
    @Test
    public void testReadCommitWithWriteStats() throws IOException {
        HoodieWriteStat stat = HoodieWriteStat.newBuilder().setFileId("file-1").build();
        HoodieCommitMetadata commit = HoodieCommitMetadata.newBuilder()
                .setPartitionToWriteStats(Collections.singletonMap("p=1", Collections.singletonList(stat)))
                .build();
        byte[] bytes = TimelineMetadataUtils.serializeAvroMetadata(commit, HoodieCommitMetadata.class).get();

        HoodieCommitMetadata restored = TimelineMetadataUtils.deserializeAvroMetadata(
                new ByteArrayInputStream(bytes), HoodieCommitMetadata.class);
        Assertions.assertEquals("file-1", restored.getPartitionToWriteStats().get("p=1").get(0).getFileId());
    }
}
