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

import org.apache.doris.nereids.trees.plans.commands.insert.BatchInsertIntoTableCommand;
import org.apache.doris.nereids.trees.plans.commands.insert.InsertIntoTableCommand;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TTxnParams;
import org.apache.doris.transaction.TransactionEntry;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TransactionInsertValuesParseTest {
    private final NereidsParser parser = new NereidsParser();
    private ConnectContext context;

    @BeforeEach
    void setUp() {
        context = new ConnectContext();
        context.setDatabase("test");
        TransactionEntry transaction = new TransactionEntry();
        transaction.setTxnConf(new TTxnParams().setNeedTxn(true));
        context.setTxnEntry(transaction);
        context.setThreadLocalInfo();
    }

    @AfterEach
    void tearDown() {
        ConnectContext.remove();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "CAST(CURRENT_TIMESTAMP(6) AS TIMESTAMPTZ(6))",
            "TRY_CAST(CURRENT_TIMESTAMP(6) AS TIMESTAMPTZ(6))",
            "CAST(ABS(-1) AS BIGINT)",
            "ABS(CAST(ABS(-1) AS BIGINT)) + 1",
            "CAST(CAST(CURRENT_TIMESTAMP(6) AS DATETIME(6)) AS TIMESTAMPTZ(6))",
            "CURRENT_TIMESTAMP(6)",
            "CAST('2024-01-04 01:00:00+00:00' AS TIMESTAMPTZ(6))"
    })
    void parseCastsBeforeFunctionBinding(String expression) {
        Assertions.assertInstanceOf(BatchInsertIntoTableCommand.class,
                parser.parseSingle("INSERT INTO clock VALUES (1, " + expression + ")"));
    }

    @Test
    void subqueriesKeepTheQueryInsertPath() {
        Assertions.assertInstanceOf(InsertIntoTableCommand.class,
                parser.parseSingle("INSERT INTO clock VALUES (1, CAST((SELECT 2) AS BIGINT))"));
        Assertions.assertInstanceOf(InsertIntoTableCommand.class,
                parser.parseSingle("INSERT INTO clock SELECT 1, 2"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"CAST(id AS BIGINT)", "CAST(@value AS BIGINT)",
            "CAST(CAST(ABS(-1) AS TIME) AS DATETIME)"})
    void nonConstantsKeepTheQueryInsertPath(String expression) {
        Assertions.assertInstanceOf(InsertIntoTableCommand.class,
                parser.parseSingle("INSERT INTO clock VALUES (1, " + expression + ")"));
    }

    @Test
    void nonTransactionalInsertKeepsItsCommand() {
        context.setTxnEntry(null);
        Assertions.assertInstanceOf(InsertIntoTableCommand.class,
                parser.parseSingle("INSERT INTO clock VALUES "
                        + "(1, CAST(CURRENT_TIMESTAMP(6) AS TIMESTAMPTZ(6)))"));
    }
}
