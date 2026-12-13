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

package org.apache.doris.nereids.parser;

import org.apache.doris.analysis.StmtType;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.trees.plans.commands.AdminCompactTableCommand;
import org.apache.doris.nereids.trees.plans.commands.AdminCompactTabletCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class AdminCompactTabletParserTest {
    private final NereidsParser parser = new NereidsParser();

    @Test
    public void testParseTabletCompaction() {
        LogicalPlan plan = parser.parseSingle("ADMIN COMPACT TABLET 12345 PROPERTIES (\"type\" = \"full\")");
        Assertions.assertInstanceOf(AdminCompactTabletCommand.class, plan);
        Assertions.assertEquals(StmtType.ADMIN, plan.stmtType());
        Assertions.assertEquals(12345L, ((AdminCompactTabletCommand) plan).getTabletId());
    }

    @Test
    public void testSegmentLimitForTableAndTablet() {
        String properties = " PROPERTIES ('MAX_SEGMENTS_PER_ROWSET' = '2', 'Type' = 'Full')";
        Assertions.assertInstanceOf(AdminCompactTableCommand.class,
                parser.parseSingle("ADMIN COMPACT TABLE t PARTITION (p)" + properties));
        Assertions.assertInstanceOf(AdminCompactTabletCommand.class,
                parser.parseSingle("ADMIN COMPACT TABLET 12345" + properties));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "",
            "WHERE TYPE = 'full'",
            "PROPERTIES ()",
            "PROPERTIES ('mode' = 'full')",
            "PROPERTIES ('max_segments_per_rowset' = '1')",
            "PROPERTIES ('type' = 'full', 'max_segments_per_rowset' = '1', 'MAX_SEGMENTS_PER_ROWSET' = '2')",
            "PROPERTIES ('type' = 'base', 'type' = 'full')",
            "PROPERTIES ('type' = 'full', 'mode' = 'base')",
            "PROPERTIES ('type' = 'base') WHERE TYPE = 'full'"
    })
    public void testRejectInvalidCompactionClauses(String clause) {
        Assertions.assertThrows(ParseException.class,
                () -> parser.parseSingle("ADMIN COMPACT TABLE t PARTITION (p) " + clause));
        Assertions.assertThrows(ParseException.class,
                () -> parser.parseSingle("ADMIN COMPACT TABLET 12345 " + clause));
    }
}
