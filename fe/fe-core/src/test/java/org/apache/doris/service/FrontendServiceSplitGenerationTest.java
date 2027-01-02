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

package org.apache.doris.service;

import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.split.SplitBatchResult;
import org.apache.doris.datasource.split.SplitSource;
import org.apache.doris.datasource.split.SplitSourceManager;
import org.apache.doris.thrift.TFetchSplitBatchRequest;
import org.apache.doris.thrift.TFetchSplitBatchResult;
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TStatusCode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;

public class FrontendServiceSplitGenerationTest {
    @ParameterizedTest
    @CsvSource({"false,0", "true,0", "true,100"})
    void sameProcessAndLegacyRequestsConsumeOneBatch(boolean setUuid, long uuid) throws Exception {
        Env env = Mockito.mock(Env.class);
        ExecuteEnv execute = Mockito.mock(ExecuteEnv.class);
        SplitSourceManager manager = Mockito.mock(SplitSourceManager.class);
        SplitSource source = Mockito.mock(SplitSource.class);
        List<TScanRangeLocations> batch = List.of(new TScanRangeLocations());
        Mockito.when(execute.getProcessUUID()).thenReturn(100L);
        Mockito.when(env.getSplitSourceManager()).thenReturn(manager);
        Mockito.when(manager.getSplitSource(7)).thenReturn(source);
        Mockito.when(source.getNextBatch(3)).thenReturn(batch);
        TFetchSplitBatchRequest request = new TFetchSplitBatchRequest()
                .setSplitSourceId(7).setMaxNumSplits(3);
        if (setUuid) {
            request.setFeProcessUuid(uuid);
        }
        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            TFetchSplitBatchResult result = new FrontendServiceImpl(execute).fetchSplitBatch(request);
            Assertions.assertEquals(TStatusCode.OK, result.getStatus().getStatusCode());
            Assertions.assertInstanceOf(SplitBatchResult.class, result);
            Assertions.assertEquals(batch, result.getSplits());
            Mockito.verify(source).getNextBatch(3);
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {99, 101})
    void anotherProcessCannotConsumeAReusedSplitId(long uuid) throws Exception {
        Env env = Mockito.mock(Env.class);
        ExecuteEnv execute = Mockito.mock(ExecuteEnv.class);
        SplitSourceManager manager = Mockito.mock(SplitSourceManager.class);
        SplitSource source = Mockito.mock(SplitSource.class);
        Mockito.when(execute.getProcessUUID()).thenReturn(100L);
        Mockito.when(env.getSplitSourceManager()).thenReturn(manager);
        // A restarted FE can register another query under the same process-local source id.
        Mockito.when(manager.getSplitSource(7)).thenReturn(source);
        TFetchSplitBatchRequest request = new TFetchSplitBatchRequest()
                .setSplitSourceId(7).setMaxNumSplits(3).setFeProcessUuid(uuid);
        try (MockedStatic<Env> environments = Mockito.mockStatic(Env.class)) {
            environments.when(Env::getCurrentEnv).thenReturn(env);
            TFetchSplitBatchResult result = new FrontendServiceImpl(execute).fetchSplitBatch(request);
            Assertions.assertEquals(TStatusCode.NOT_FOUND, result.getStatus().getStatusCode());
            Assertions.assertFalse(result.isSetSplits());
            Assertions.assertEquals(List.of("Split source belongs to a different frontend process"),
                    result.getStatus().getErrorMsgs());
            Mockito.verifyNoInteractions(manager, source);
        }
    }
}
