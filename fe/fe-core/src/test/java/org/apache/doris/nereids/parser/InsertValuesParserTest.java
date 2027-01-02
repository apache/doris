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
import org.apache.doris.nereids.DorisParserBaseVisitor;
import org.apache.doris.nereids.analyzer.UnboundInlineTable;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.sqlparser.DorisSqlParser;

import com.google.common.collect.ImmutableMap;
import org.antlr.v4.runtime.CommonTokenStream;
import org.antlr.v4.runtime.ParserRuleContext;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

class InsertValuesParserTest extends ParserTestBase {
    private final NereidsParser parser = new NereidsParser();

    @Test
    void onlyCompactCompleteLiteralRows() {
        String sql = "INSERT INTO t VALUES (1,'x',NULL,true,false,1.20,3e2), (1,2+3), "
                + "(DEFAULT,1), (?,1), (-1,2), (1,/* comment */2), (), (1,2); "
                + "VALUES (1,2); INSERT INTO t SELECT * FROM (VALUES (1,2)) v";
        DorisLexer lexer = new DorisSqlParser().newLexer(sql);
        lexer.isLeanTokenMode = true;
        CommonTokenStream tokens = new CommonTokenStream(lexer);
        tokens.fill();
        List<DorisParser.RowConstructorContext> rows = rows(
                NereidsParser.toAst(tokens, DorisParser::multiStatements, true));
        Assertions.assertEquals(10, rows.size());
        for (int i = 0; i < rows.size(); i++) {
            DorisParser.RowConstructorContext row = rows.get(i);
            boolean compact = i == 0 || i == 7;
            Assertions.assertEquals(compact, row.literalTokens != null, "row " + i);
            Assertions.assertEquals(compact || i == 6 ? 0 : 2, row.rowConstructorItem().size());
        }
        List<DorisParser.RowConstructorContext> full = rows(
                NereidsParser.toAst(sql, DorisParser::multiStatements));
        Assertions.assertEquals(7, full.get(0).rowConstructorItem().size());
        Assertions.assertEquals("(1,2)", full.get(7).getText());
    }

    private List<DorisParser.RowConstructorContext> rows(ParserRuleContext tree) {
        List<DorisParser.RowConstructorContext> rows = new ArrayList<>();
        new DorisParserBaseVisitor<Void>() {
            @Override
            public Void visitRowConstructor(DorisParser.RowConstructorContext ctx) {
                rows.add(ctx);
                return null;
            }
        }.visit(tree);
        return rows;
    }

    @Test
    void preserveLiteralTypesNamesAndIdsAcrossRows() {
        String sql = "INSERT INTO internal.db1.t VALUES "
                + "(1,1,32768,9223372036854775808,1.20,1.2e3,True,FALSE,NULL,'甲''乙'), "
                + "(-1,2,3,4,5,6,7,8,9,10), (1,1,2,3,4,5,6,7,8,9)";
        int[] visited = {0};
        LogicalPlanBuilder full = new LogicalPlanBuilder(ImmutableMap.of()) {
            @Override
            public NamedExpression visitRowConstructorItem(DorisParser.RowConstructorItemContext ctx) {
                visited[0]++;
                return super.visitRowConstructorItem(ctx);
            }
        };
        List<List<NamedExpression>> expected = parseRows(sql, full);
        Assertions.assertEquals(30, visited[0]);
        List<List<NamedExpression>> actual = parseRows(sql, null);
        Assertions.assertEquals(3, actual.size());
        Set<ExprId> ids = new HashSet<>();
        for (int i = 0; i < actual.size(); i++) {
            Assertions.assertEquals(10, actual.get(i).size());
            for (int j = 0; j < actual.get(i).size(); j++) {
                Alias before = (Alias) expected.get(i).get(j);
                Alias after = (Alias) actual.get(i).get(j);
                Assertions.assertTrue(ids.add(after.getExprId()));
                Assertions.assertEquals(before.getExprId(), after.getExprId());
                Assertions.assertEquals(before.getName(), after.getName());
                Assertions.assertEquals(before.child().getClass(), after.child().getClass());
                Assertions.assertEquals(before.child(), after.child());
                Assertions.assertEquals(before.getDataType(), after.getDataType());
                Assertions.assertEquals(before.getOrigin().toString(), after.getOrigin().toString());
            }
        }
    }

    private List<List<NamedExpression>> parseRows(String sql, LogicalPlanBuilder builder) {
        InsertIntoTableCommand insert = (InsertIntoTableCommand) parser.parseMultiple(sql, builder).get(0).first;
        return ((UnboundInlineTable) insert.getLogicalQuery().child(0)).getConstantExprsList();
    }

    @Test
    void preserveParametersAndErrors() {
        String prefix = "INSERT INTO internal.db1.t VALUES (1,2), ";
        Assertions.assertEquals(2, parser.parseMultiple(prefix + "(?,3), (4,5), (6,?)")
                .get(0).second.getPlaceholders().size());
        for (String row : List.of("(1,)", "(1,2", "(1 2)", "(1,2),")) {
            ParseException expected = Assertions.assertThrows(ParseException.class, () ->
                    parser.parseMultiple(prefix + row, new LogicalPlanBuilder(ImmutableMap.of())));
            ParseException actual = Assertions.assertThrows(ParseException.class, () ->
                    parser.parseMultiple(prefix + row));
            Assertions.assertEquals(expected.getMessage(), actual.getMessage());
        }
    }
}
