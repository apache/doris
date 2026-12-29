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

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.FeConstants;
import org.apache.doris.datasource.storage.StorageAdapter;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Map;

class HdfsTableValuedFunctionTest {
    @Test
    void rejectsConflictingSpellingsBeforeListing() {
        AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                () -> new HdfsTableValuedFunction(Map.of("uri", "hdfs://ns/data/file.parquet", "format", "parquet",
                        "fs.defaultFS", "hdfs://ns", "FS.DEFAULTFS", "hdfs://other")));
        Assertions.assertTrue("Conflicting Hadoop property: fs.defaultFS".equalsIgnoreCase(error.getDetailMessage()),
                error::getMessage);
    }

    @Test
    void listingReusesTheValidatedBindingForMixedCaseProperties() throws Exception {
        boolean previous = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            HdfsTableValuedFunction tvf = new HdfsTableValuedFunction(Map.of(
                    "uri", "hdfs://ns/data/file.parquet", "format", "parquet",
                    "FS.DEFAULTFS", "hdfs://ns", "HADOOP.USERNAME", "reader"));
            StorageAdapter listing = tvf.getBrokerDesc().getStorageAdapter();
            Assertions.assertSame(tvf.storageAdapter, listing);
            Assertions.assertEquals("hdfs://ns", listing.getBackendConfigProperties().get("fs.defaultFS"));
            Assertions.assertEquals("reader", listing.getBackendConfigProperties().get("hadoop.username"));
        } finally {
            FeConstants.runningUnitTest = previous;
        }
    }
}
