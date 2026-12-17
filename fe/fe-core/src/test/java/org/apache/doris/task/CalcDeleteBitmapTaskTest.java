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

package org.apache.doris.task;

import org.apache.doris.thrift.TCalcDeleteBitmapRequest;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;

public class CalcDeleteBitmapTaskTest {

    @Test
    public void testToThriftSetsTimeoutMsWhenPositive() {
        CalcDeleteBitmapTask task = new CalcDeleteBitmapTask(
                10001L, 99L, 1L, Collections.emptyList(), 99L, null, 60000L);
        TCalcDeleteBitmapRequest req = task.toThrift();
        Assertions.assertTrue(req.isSetTimeoutMs());
        Assertions.assertEquals(60000L, req.getTimeoutMs());
    }

    @Test
    public void testToThriftOmitsTimeoutMsWhenNonPositive() {
        CalcDeleteBitmapTask defaultTask = new CalcDeleteBitmapTask(
                10001L, 99L, 1L, Collections.emptyList(), 99L, null);
        TCalcDeleteBitmapRequest defaultReq = defaultTask.toThrift();
        Assertions.assertFalse(defaultReq.isSetTimeoutMs());

        CalcDeleteBitmapTask zeroTask = new CalcDeleteBitmapTask(
                10001L, 99L, 1L, Collections.emptyList(), 99L, null, 0L);
        TCalcDeleteBitmapRequest zeroReq = zeroTask.toThrift();
        Assertions.assertFalse(zeroReq.isSetTimeoutMs());
    }
}
