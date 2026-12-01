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

package org.apache.doris.nereids.trees.plans.commands.insert;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.rules.expression.rules.FoldConstantRuleOnFE;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.TryCast;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeV2Literal;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.proto.InternalService;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.thrift.TTxnParams;
import org.apache.doris.transaction.TransactionEntry;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.List;
import java.util.stream.Stream;

class BatchInsertValuesValidationTest {
    static Stream<Expression> unevaluatedTimeCasts() {
        Expression time = new TimeV2Literal("00:00:01");
        Expression datetime = new Cast(time, DateTimeV2Type.SYSTEM_DEFAULT);
        return Stream.of(datetime, new TryCast(time, DateTimeV2Type.SYSTEM_DEFAULT),
                new Cast(time, DateV2Type.INSTANCE), new Cast(datetime, StringType.INSTANCE));
    }

    @ParameterizedTest
    @MethodSource("unevaluatedTimeCasts")
    void rejectsAllRowsBeforeChangingTheTransactionBuffer(Expression expression) {
        ConnectContext context = startedTransaction();
        TransactionEntry transaction = context.getTxnEntry();
        InternalService.PDataRow previous = InternalService.PDataRow.newBuilder()
                .addCol(InternalService.PDataColumn.newBuilder().setValue("previous statement"))
                .build();
        transaction.getDataToSend().add(previous);
        transaction.setRowsInTransaction(1);
        // SEC_TO_TIME(1) folds to this TIME literal, but its enclosing date cast cannot fold.
        Expression folded = FoldConstantRuleOnFE.evaluateWithoutContext(expression);
        List<List<NamedExpression>> rows = List.of(
                List.of(new Alias(new StringLiteral("first row of rejected statement"))),
                List.of(new Alias(folded)));
        Assertions.assertThrows(AnalysisException.class,
                () -> InsertUtils.executeBatchInsertTransaction(context, "db", "tbl", List.of(), rows),
                () -> "Unevaluated cast was buffered: " + transaction.getDataToSend());
        Assertions.assertEquals(List.of(previous), transaction.getDataToSend());
        Assertions.assertEquals(1, transaction.getRowsInTransaction());
    }

    @Test
    void acceptsDeterministicCastWrappersAndFoldedNull() {
        ConnectContext context = startedTransaction();
        Expression nullDate = FoldConstantRuleOnFE.evaluateWithoutContext(
                new Cast(new NullLiteral(TimeV2Type.SYSTEM_DEFAULT), DateTimeV2Type.SYSTEM_DEFAULT));
        InsertUtils.executeBatchInsertTransaction(context, "db", "tbl", List.of(), List.of(
                List.of(new Alias(new Cast(new TimeV2Literal("00:00:01"), StringType.INSTANCE))),
                List.of(new Alias(new Cast(new StringLiteral("[1, 2]"), ArrayType.of(IntegerType.INSTANCE)))),
                List.of(new Alias(nullDate))));
        List<InternalService.PDataRow> rows = context.getTxnEntry().getDataToSend();
        Assertions.assertEquals(3, rows.size());
        Assertions.assertEquals("00:00:01", rows.get(0).getCol(0).getValue());
        Assertions.assertEquals("[1, 2]", rows.get(1).getCol(0).getValue());
        Assertions.assertEquals("\\N", rows.get(2).getCol(0).getValue());
        Assertions.assertEquals(3, context.getTxnEntry().getRowsInTransaction());
    }

    private static ConnectContext startedTransaction() {
        ConnectContext context = new ConnectContext();
        TransactionEntry transaction = new TransactionEntry();
        transaction.setTxnConf(new TTxnParams().setNeedTxn(true).setTxnId(1).setDb("db").setTbl("tbl"));
        transaction.setLabel("batch_values_validation");
        context.setTxnEntry(transaction);
        return context;
    }
}
