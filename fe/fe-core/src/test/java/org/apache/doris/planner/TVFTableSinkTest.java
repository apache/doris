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

import org.apache.doris.analysis.OutFileClause;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.thrift.TTVFTableSink;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;

class TVFTableSinkTest {
    @ParameterizedTest
    @CsvSource({
            "viewfs:///data/out_, viewfs:///",
            "viewfs://warehouse/data/out_, viewfs://warehouse",
            "hdfs://nn:8020/data/out_, hdfs://nn:8020",
            "jfs://volume/data/out_, jfs://volume"
    })
    void derivesDefaultFsForBothWriters(String path, String expected) throws AnalysisException {
        TVFTableSink sink = new TVFTableSink(new PlanNodeId(0), "hdfs",
                Map.of("file_path", path, "format", "csv", "dfs.replication", "2"), List.of());
        sink.bindDataSink();

        TTVFTableSink thrift = sink.toThrift().getTvfTableSink();
        Assertions.assertEquals(path, thrift.getFilePath());
        Assertions.assertEquals(expected, thrift.getProperties().get("fs.defaultFS"));
        Assertions.assertEquals(expected, thrift.getHadoopConfig().get("fs.defaultFS"));
        Assertions.assertEquals("2", thrift.getProperties().get("dfs.replication"));
    }

    @Test
    void outfileKeepsDefaultViewFsMountTable() throws UserException {
        OutFileClause outfile = new OutFileClause("viewfs:///data/out_", "csv",
                Map.of("hadoop.username", "doris", "dfs.replication", "2"));
        outfile.analyze(List.of(), List.of(), false);

        Map<String, String> backend = outfile.getBrokerDesc().getBackendConfigProperties();
        Assertions.assertEquals("viewfs:///", backend.get("fs.defaultFS"));
        Assertions.assertEquals("2", backend.get("dfs.replication"));
    }
}
