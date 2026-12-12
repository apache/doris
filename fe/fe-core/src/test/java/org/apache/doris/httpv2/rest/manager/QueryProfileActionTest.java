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

package org.apache.doris.httpv2.rest.manager;

import org.apache.doris.common.proc.BaseProcResult;
import org.apache.doris.common.proc.CurrentQueryStatisticsProcDir;
import org.apache.doris.common.util.QueryStatisticsFormatter;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

class QueryProfileActionTest {
    @Test
    void normalizesCurrentQueryRowsFromOldAndNewFrontends() {
        List<String> currentTitles = Lists.newArrayList(CurrentQueryStatisticsProcDir.TITLE_NAMES);
        currentTitles.add(0, "Frontend");
        List<String> currentRow = Lists.newArrayList(currentTitles);
        NodeAction.NodeInfo current = new NodeAction.NodeInfo(currentTitles, ImmutableList.of(currentRow));
        Assertions.assertEquals(ImmutableList.of(currentRow), QueryProfileAction.normalizeCurrentQueryRows(current));

        List<String> oldTitles = currentTitles.subList(0, currentTitles.size() - 2);
        List<String> oldRow = Lists.newArrayList(oldTitles);
        NodeAction.NodeInfo old = new NodeAction.NodeInfo(oldTitles, ImmutableList.of(oldRow));
        List<String> normalizedOld = QueryProfileAction.normalizeCurrentQueryRows(old).get(0);
        Assertions.assertEquals(currentTitles.size(), normalizedOld.size());
        Assertions.assertEquals(oldRow, normalizedOld.subList(0, oldRow.size()));
        Assertions.assertEquals(QueryStatisticsFormatter.getScanBytes(0),
                normalizedOld.get(currentTitles.size() - 2));
        Assertions.assertEquals(QueryStatisticsFormatter.getScanBytes(0),
                normalizedOld.get(currentTitles.size() - 1));

        List<String> reversedTitles = Lists.newArrayList(currentTitles);
        Collections.reverse(reversedTitles);
        NodeAction.NodeInfo reversed = new NodeAction.NodeInfo(reversedTitles, ImmutableList.of(reversedTitles));
        Assertions.assertEquals(currentRow, QueryProfileAction.normalizeCurrentQueryRows(reversed).get(0));
    }

    @Test
    void rejectsMalformedCurrentQueryRows() {
        List<String> titles = Lists.newArrayList(CurrentQueryStatisticsProcDir.TITLE_NAMES);
        titles.add(0, "Frontend");
        NodeAction.NodeInfo malformed = new NodeAction.NodeInfo(titles, ImmutableList.of(ImmutableList.of("too short")));
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> QueryProfileAction.normalizeCurrentQueryRows(malformed));
    }

    @Test
    void legacyPeerRequestPreservesOldRowWidth() {
        BaseProcResult result = new BaseProcResult();
        result.setNames(CurrentQueryStatisticsProcDir.TITLE_NAMES);
        List<String> row = Lists.newArrayList(CurrentQueryStatisticsProcDir.TITLE_NAMES);
        result.addRow(row);
        NodeAction.NodeInfo legacy = QueryProfileAction.currentQueryPeerResult(result, false, "peer");
        Assertions.assertEquals(26, legacy.getColumnNames().size());
        Assertions.assertEquals(26, legacy.getRows().get(0).size());
        Assertions.assertEquals("Progress", legacy.getColumnNames().get(25));
        Assertions.assertEquals("peer", legacy.getRows().get(0).get(0));
        NodeAction.NodeInfo extended = QueryProfileAction.currentQueryPeerResult(result, true, "peer");
        Assertions.assertEquals(28, extended.getColumnNames().size());
        Assertions.assertEquals(28, extended.getRows().get(0).size());
        Assertions.assertEquals("SpillReadBytesFromRemoteStorage", extended.getRows().get(0).get(27));
        Assertions.assertEquals(27, row.size());
    }
}
