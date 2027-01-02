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

import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.exceptions.ParseException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.FractionalLiteral;
import org.apache.doris.nereids.types.DataType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class IdentifierContextTest extends ParserTestBase {
    private final NereidsParser parser = new NereidsParser();

    @Test
    void parseExponentAsNumberRegardlessOfWhitespace() {
        for (String text : List.of("1e3", "1E3", "2e00")) {
            Expression number = parser.parseExpression(text);
            Assertions.assertInstanceOf(FractionalLiteral.class, number);
            Assertions.assertEquals(parser.parseExpression(text + " "), number);
            Assertions.assertInstanceOf(UnboundSlot.class, parser.parseExpression("`" + text + "`"));
        }
    }

    @Test
    void distinguishBareFunctionsFromQuotedColumns() {
        for (String text : List.of("current_date", "CURRENT_TIME", "current_timestamp", "Current_User",
                "session_user", "localtime", "localtimestamp")) {
            Expression function = parser.parseExpression(text);
            Assertions.assertFalse(function instanceof UnboundSlot, text);
            Assertions.assertEquals(parser.parseExpression(text + " ").getClass(), function.getClass(), text);
            Assertions.assertInstanceOf(UnboundSlot.class, parser.parseExpression("`" + text + "`"));
        }
    }

    @Test
    void deferOtherTokenKindsToTheGrammar() {
        for (String text : List.of("7y", "6S", "1L", "3bd", "1E2BD", "$$text$$")) {
            Assertions.assertThrows(ParseException.class, () -> parser.parseExpression(text), text);
        }
    }

    @Test
    void preserveStructFieldQuotingOnRoundTrip() {
        for (String name : List.of("1e3", "7y", "6s", "1l", "3bd", "1e2bd", "123", "$$text$$")) {
            String sql = "STRUCT<`" + name + "`:LARGEINT>";
            DataType type = parser.parseDataType(sql);
            Assertions.assertEquals(sql, type.toSql());
            Assertions.assertEquals(type, parser.parseDataType(type.toSql()));
        }
    }

    @Test
    void allowIdentifiersInTheirOwnContext() {
        for (String name : List.of("1e3x", "123abc", "_x", "a$b", "current_date")) {
            String sql = "STRUCT<" + name + ":INT>";
            Assertions.assertEquals(sql, parser.parseDataType(sql).toSql());
        }
        for (String name : List.of("1e3x", "123abc", "_x", "a$b")) {
            Assertions.assertInstanceOf(UnboundSlot.class, parser.parseExpression(name));
        }
    }
}
