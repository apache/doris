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

import org.apache.doris.nereids.DorisLexer;
import org.apache.doris.nereids.DorisParser;
import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;

import com.google.common.collect.ImmutableMap;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.misc.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class StringLiteralAliasTest extends ParserTestBase {
    @Test
    void preserveDecodedAndExplicitNames() {
        LogicalPlan plan = new NereidsParser().parseSingle(
                "SELECT '  甲''乙\\0tail', '', ' value' AS label_text, 00042, 1 + 2");
        List<? extends Expression> columns = plan.child(0).getExpressions();
        Alias implicit = (Alias) columns.get(0);
        Assertions.assertEquals("甲'乙", implicit.getName());
        Assertions.assertTrue(implicit.isNameFromChild());
        Assertions.assertEquals("", ((Alias) columns.get(1)).getName());
        Alias explicit = (Alias) columns.get(2);
        Assertions.assertEquals("label_text", explicit.getName());
        Assertions.assertFalse(explicit.isNameFromChild());
        Assertions.assertEquals("00042", ((Alias) columns.get(3)).getName());
        Assertions.assertEquals("1 + 2", ((UnboundAlias) columns.get(4)).getAlias().orElseThrow());
    }

    @Test
    void avoidReadingTheWholeExpressionForAStringName() {
        String value = "abcdefgh".repeat(512);
        String sql = "SELECT ('" + value + "')";
        // Reading the token to decode it is necessary. Reading the enclosing parentheses is not.
        CaseInsensitiveStream input = new CaseInsensitiveStream(CharStreams.fromString(sql)) {
            @Override
            public String getText(Interval interval) {
                Assertions.assertFalse(interval.a == sql.indexOf('(') && interval.b == sql.length() - 1);
                return super.getText(interval);
            }
        };
        CommonTokenStream tokens = new CommonTokenStream(new DorisLexer(input));
        tokens.fill();
        LogicalPlan plan = (LogicalPlan) new LogicalPlanBuilder(ImmutableMap.of())
                .visit(NereidsParser.toAst(tokens, DorisParser::singleStatement));
        Assertions.assertEquals(value, ((Alias) plan.child(0).getExpressions().get(0)).getName());
    }
}
