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

package org.apache.doris.common.util;

import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;

import com.google.common.collect.Range;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class RangeUtilsTest {
    private static Range<PartitionKey> range(int lower, int upper) throws AnalysisException {
        List<Column> columns = List.of(new Column("k", Type.INT));
        return Range.closedOpen(
                PartitionKey.createPartitionKey(List.of(new PartitionValue(Integer.toString(lower))), columns),
                PartitionKey.createPartitionKey(List.of(new PartitionValue(Integer.toString(upper))), columns));
    }

    @Test
    void overlapIdentifiesRejectedRange() throws Exception {
        Range<PartitionKey> requested = range(10, 20);
        for (Range<PartitionKey> existing : List.of(range(0, 15), range(15, 25), range(12, 18),
                range(0, 30), range(10, 20))) {
            RangeUtils.RangeOverlapException error = Assertions.assertThrows(RangeUtils.RangeOverlapException.class,
                    () -> RangeUtils.checkRangeIntersect(requested, existing));
            Assertions.assertEquals(requested, error.getRange());
            Assertions.assertTrue(error.getMessage().endsWith(
                    "Range " + requested + " is intersected with range: " + existing));
        }
    }

    @Test
    void adjacentAndDisjointRangesRemainValid() throws Exception {
        Range<PartitionKey> requested = range(10, 20);
        for (Range<PartitionKey> existing : List.of(range(0, 10), range(20, 30), range(0, 5), range(25, 30))) {
            Assertions.assertDoesNotThrow(() -> RangeUtils.checkRangeIntersect(requested, existing));
        }
    }
}
