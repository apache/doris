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

package org.apache.doris.statistics.cache;

import org.apache.doris.statistics.util.StatisticsUtil;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

class HistogramCacheLoaderTest {

    @Test
    void testDoLoadEscapesColumnName() {
        String injectedCol = "x') OR ('1'='1${tblId}";
        StatisticsCacheKey key = new StatisticsCacheKey(0L, 10L, 20L, -1L, injectedCol);
        HistogramCacheLoader loader = new HistogramCacheLoader();

        List<String> executedSqls = new ArrayList<>();
        try (MockedStatic<StatisticsUtil> mockedUtil = Mockito.mockStatic(StatisticsUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            mockedUtil.when(() -> StatisticsUtil.execStatisticQuery(ArgumentMatchers.anyString()))
                    .thenAnswer(invocation -> {
                        executedSqls.add(invocation.getArgument(0));
                        return Collections.emptyList();
                    });

            loader.doLoad(key);
        }

        Assertions.assertEquals(1, executedSqls.size());
        Assertions.assertTrue(
                executedSqls.get(0).contains("CONCAT('20', '-', -1, '-', '" + StatisticsUtil.escapeSQL(injectedCol)
                        + "')"),
                "Unexpected SQL: " + executedSqls.get(0));
    }
}
