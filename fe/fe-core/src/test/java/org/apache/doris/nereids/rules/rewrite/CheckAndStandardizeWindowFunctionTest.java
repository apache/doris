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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.rules.analysis.WindowFunctionChecker;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.OrderExpression;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.WindowExpression;
import org.apache.doris.nereids.trees.expressions.WindowFrame;
import org.apache.doris.nereids.trees.expressions.WindowFrame.FrameBoundary;
import org.apache.doris.nereids.trees.expressions.WindowFrame.FrameUnitsType;
import org.apache.doris.nereids.trees.expressions.functions.agg.Sum;
import org.apache.doris.nereids.trees.expressions.functions.window.DenseRank;
import org.apache.doris.nereids.trees.expressions.functions.window.FirstValue;
import org.apache.doris.nereids.trees.expressions.functions.window.Lag;
import org.apache.doris.nereids.trees.expressions.functions.window.LastValue;
import org.apache.doris.nereids.trees.expressions.functions.window.Lead;
import org.apache.doris.nereids.trees.expressions.functions.window.Rank;
import org.apache.doris.nereids.trees.expressions.functions.window.RowNumber;
import org.apache.doris.nereids.trees.expressions.functions.window.WindowFunction;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.BooleanLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Interval;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalWindow;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.MemoTestUtils;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.nereids.util.PlanConstructor;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigInteger;
import java.util.List;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class CheckAndStandardizeWindowFunctionTest implements MemoPatternMatchSupported {

    private LogicalPlan rStudent;
    private NamedExpression gender;
    private NamedExpression age;
    private List<Expression> partitionKeyList;
    private List<OrderExpression> orderKeyList;
    private WindowFrame defaultWindowFrame;

    private LogicalPlan rEvent;
    private NamedExpression eventDate;
    private NamedExpression eventTs;
    private NamedExpression eventVal;
    private List<OrderExpression> dateOrderKeyList;
    private List<OrderExpression> tsOrderKeyList;
    private List<OrderExpression> multiOrderKeyList;

    @BeforeAll
    public final void beforeAll() {
        rStudent = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(), PlanConstructor.student, ImmutableList.of());

        gender = rStudent.getOutput().get(1).toSlot();
        age = rStudent.getOutput().get(3).toSlot();
        partitionKeyList = ImmutableList.of(gender);
        orderKeyList = ImmutableList.of(new OrderExpression(new OrderKey(age, true, true)));
        defaultWindowFrame = new WindowFrame(FrameUnitsType.RANGE,
            FrameBoundary.newPrecedingBoundary(), FrameBoundary.newCurrentRowBoundary());

        rEvent = new LogicalOlapScan(StatementScopeIdGenerator.newRelationId(), PlanConstructor.event, ImmutableList.of());

        eventDate = rEvent.getOutput().get(2).toSlot();
        eventTs = rEvent.getOutput().get(3).toSlot();
        eventVal = rEvent.getOutput().get(4).toSlot();
        dateOrderKeyList = ImmutableList.of(new OrderExpression(new OrderKey(eventDate, true, true)));
        tsOrderKeyList = ImmutableList.of(new OrderExpression(new OrderKey(eventTs, true, true)));
        multiOrderKeyList = ImmutableList.of(new OrderExpression(new OrderKey(eventTs, true, true)),
                new OrderExpression(new OrderKey(eventDate, true, true)));
    }

    @Test
    public void testRankAndDenseRank() {
        WindowFrame requiredFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(), FrameBoundary.newCurrentRowBoundary());
        List<WindowFunction> funcList = Lists.newArrayList(new Rank(), new DenseRank());

        for (WindowFunction func : funcList) {
            WindowExpression window = new WindowExpression(func, partitionKeyList, orderKeyList);
            Alias windowAlias = new Alias(window, window.toSql());
            List<NamedExpression> outputExpressions = Lists.newArrayList(windowAlias);
            Plan root = new LogicalProject<>(outputExpressions, rStudent);

            PlanChecker.from(MemoTestUtils.createConnectContext(), root)
                    .applyTopDown(new ExtractAndNormalizeWindowExpression())
                    .applyTopDown(new CheckAndStandardizeWindowFunctionAndFrame())
                    .matches(
                            logicalWindow()
                                    .when(logicalWindow -> {
                                        WindowExpression newWindow = (WindowExpression) logicalWindow.getWindowExpressions().get(0).child(0);
                                        return newWindow.getWindowFrame().get().equals(requiredFrame);
                                    })
                    );
        }
    }

    @Test
    public void testRowNumber() {
        WindowFrame requiredFrame = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newPrecedingBoundary(), FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new RowNumber(), partitionKeyList, orderKeyList);
        Alias windowAlias = new Alias(window, window.toSql());
        List<NamedExpression> outputExpressions = Lists.newArrayList(windowAlias);
        Plan root = new LogicalWindow<>(outputExpressions, rStudent);

        PlanChecker.from(MemoTestUtils.createConnectContext(), root)
                .applyTopDown(new ExtractAndNormalizeWindowExpression())
                .applyTopDown(new CheckAndStandardizeWindowFunctionAndFrame())
                .matches(
                        logicalWindow()
                                .when(logicalWindow -> {
                                    WindowExpression newWindow = (WindowExpression) logicalWindow.getWindowExpressions().get(0).child(0);
                                    return newWindow.getWindowFrame().get().equals(requiredFrame);
                                })
                );
    }

    @Test
    public void testLead() {
        WindowFrame requiredFrame = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newPrecedingBoundary(), FrameBoundary.newFollowingBoundary(new IntegerLiteral(5)));
        WindowExpression window = new WindowExpression(new Lead(age, new IntegerLiteral(5), new IntegerLiteral(0)),
                partitionKeyList, orderKeyList);
        Alias windowAlias = new Alias(window, window.toSql());
        List<NamedExpression> outputExpressions = Lists.newArrayList(windowAlias);
        Plan root = new LogicalWindow<>(outputExpressions, rStudent);

        PlanChecker.from(MemoTestUtils.createConnectContext(), root)
                .applyTopDown(new ExtractAndNormalizeWindowExpression())
                .applyTopDown(new CheckAndStandardizeWindowFunctionAndFrame())
                .matches(
                        logicalWindow()
                        .when(logicalWindow -> {
                            WindowExpression newWindow = (WindowExpression) logicalWindow.getWindowExpressions().get(0).child(0);
                            return newWindow.getWindowFrame().get().equals(requiredFrame);
                        })
                );
    }

    @Test
    public void testLag() {
        WindowFrame requiredFrame = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newPrecedingBoundary(), FrameBoundary.newPrecedingBoundary(new IntegerLiteral(5)));
        WindowExpression window = new WindowExpression(new Lag(age, new IntegerLiteral(5), new IntegerLiteral(0)),
                partitionKeyList, orderKeyList);
        Alias windowAlias = new Alias(window, window.toSql());
        List<NamedExpression> outputExpressions = Lists.newArrayList(windowAlias);
        Plan root = new LogicalWindow<>(outputExpressions, rStudent);

        PlanChecker.from(MemoTestUtils.createConnectContext(), root)
                .applyTopDown(new ExtractAndNormalizeWindowExpression())
                .applyTopDown(new CheckAndStandardizeWindowFunctionAndFrame())
                .matches(
                        logicalWindow()
                        .when(logicalWindow -> {
                            WindowExpression newWindow = (WindowExpression) logicalWindow.getWindowExpressions().get(0).child(0);
                            return newWindow.getWindowFrame().get().equals(requiredFrame);
                        })
                );
    }

    @Test
    public void testCheckWindowFrameBeforeFunc0() {
        WindowExpression window = new WindowExpression(new Rank(), partitionKeyList, Lists.newArrayList(), defaultWindowFrame);
        String errorMsg = "WindowFrame clause requires OrderBy clause";

        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testCheckWindowFrameBeforeFunc1() {
        WindowFrame windowFrame1 = new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newFollowingBoundary());
        String errorMsg1 = "WindowFrame in any window function cannot use UNBOUNDED FOLLOWING as left boundary";
        forCheckWindowFrameBeforeFunc(windowFrame1, errorMsg1);

        WindowFrame windowFrame2 = new WindowFrame(FrameUnitsType.ROWS,
                WindowFrame.FrameBoundary.newFollowingBoundary(new IntegerLiteral(3)), FrameBoundary.newCurrentRowBoundary());
        String errorMsg2 = "WindowFrame with FOLLOWING left boundary requires UNBOUNDED FOLLOWING or FOLLOWING right boundary";
        forCheckWindowFrameBeforeFunc(windowFrame2, errorMsg2);
    }

    @Test
    public void testCheckWindowFrameBeforeFunc2() {
        WindowFrame windowFrame1 = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newCurrentRowBoundary(), FrameBoundary.newPrecedingBoundary());
        String errorMsg1 = "WindowFrame in any window function cannot use UNBOUNDED PRECEDING as right boundary";
        forCheckWindowFrameBeforeFunc(windowFrame1, errorMsg1);

        WindowFrame windowFrame2 = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newCurrentRowBoundary(), FrameBoundary.newPrecedingBoundary(new IntegerLiteral(3)));
        String errorMsg2 = "WindowFrame with PRECEDING right boundary requires UNBOUNDED PRECEDING or PRECEDING left boundary";
        forCheckWindowFrameBeforeFunc(windowFrame2, errorMsg2);
    }

    @Test
    public void testCheckWindowFrameBeforeFunc3() {
        WindowFrame windowFrame1 = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new IntegerLiteral(3)), FrameBoundary.newCurrentRowBoundary());
        WindowFrame windowFrame2 = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newCurrentRowBoundary(), FrameBoundary.newFollowingBoundary(new IntegerLiteral(3)));
        WindowFrame windowFrame3 = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newCurrentRowBoundary(), FrameBoundary.newCurrentRowBoundary());
        String errorMsg = "WindowFrame with RANGE must use both UNBOUNDED boundary or one UNBOUNDED boundary and one CURRENT ROW";

        forCheckWindowFrameBeforeFunc(windowFrame1, errorMsg);
        forCheckWindowFrameBeforeFunc(windowFrame2, errorMsg);
        forCheckWindowFrameBeforeFunc(windowFrame3, errorMsg);
    }

    @Test
    public void testCheckWindowFrameBeforeFunc4() {
        WindowFrame windowFrame1 = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newPrecedingBoundary(new IntegerLiteral(-3)), FrameBoundary.newCurrentRowBoundary());
        String errorMsg1 = "BoundOffset of WindowFrame must be positive";
        forCheckWindowFrameBeforeFunc(windowFrame1, errorMsg1);

        WindowFrame windowFrame2 = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newPrecedingBoundary(new DoubleLiteral(3.5)), FrameBoundary.newCurrentRowBoundary());
        String errorMsg2 = "BoundOffset of ROWS WindowFrame must be an Integer";
        forCheckWindowFrameBeforeFunc(windowFrame2, errorMsg2);
    }

    @Test
    public void testCheckWindowFrameBeforeFunc5() {
        WindowFrame windowFrame1 = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newPrecedingBoundary(new IntegerLiteral(3)), FrameBoundary.newPrecedingBoundary(new IntegerLiteral(4)));
        String errorMsg1 = "WindowFrame with PRECEDING boundary requires that leftBoundOffset >= rightBoundOffset";
        forCheckWindowFrameBeforeFunc(windowFrame1, errorMsg1);

        WindowFrame windowFrame2 = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newFollowingBoundary(new IntegerLiteral(5)), FrameBoundary.newFollowingBoundary(new IntegerLiteral(4)));
        String errorMsg2 = "WindowFrame with FOLLOWING boundary requires that leftBoundOffset <= rightBoundOffset";
        forCheckWindowFrameBeforeFunc(windowFrame2, errorMsg2);
    }

    @Test
    public void testRangeIntervalFrameValid() {
        // DATETIME order key with DAY/HOUR interval offsets
        WindowFrame tsFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(7), Interval.TimeUnit.DAY)),
                FrameBoundary.newFollowingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.HOUR)));
        checkRangeIntervalFramePreserved(tsFrame, tsOrderKeyList);

        // DATE order key with MONTH interval offset and CURRENT ROW
        WindowFrame dateFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.MONTH)),
                FrameBoundary.newCurrentRowBoundary());
        checkRangeIntervalFramePreserved(dateFrame, dateOrderKeyList);
    }

    private void checkRangeIntervalFramePreserved(WindowFrame windowFrame, List<OrderExpression> orderKeys) {
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), orderKeys, windowFrame);
        Alias windowAlias = new Alias(window, window.toSql());
        List<NamedExpression> outputExpressions = Lists.newArrayList(windowAlias);
        Plan root = new LogicalProject<>(outputExpressions, rEvent);

        PlanChecker.from(MemoTestUtils.createConnectContext(), root)
                .applyTopDown(new ExtractAndNormalizeWindowExpression())
                .applyTopDown(new CheckAndStandardizeWindowFunctionAndFrame())
                .matches(
                        logicalWindow()
                                .when(logicalWindow -> {
                                    WindowExpression newWindow =
                                            (WindowExpression) logicalWindow.getWindowExpressions().get(0).child(0);
                                    return newWindow.getWindowFrame().get().equals(windowFrame);
                                })
                );
    }

    @Test
    public void testRangeIntervalFrameMultipleOrderBy() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.DAY)),
                FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), multiOrderKeyList, windowFrame);
        String errorMsg = "requires exactly one ORDER BY column, but got 2";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testRangeIntervalFrameInvalidOrderByType() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.DAY)),
                FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), orderKeyList, windowFrame);
        String errorMsg = "requires ORDER BY column of type DATE, DATEV2, DATETIME or DATETIMEV2";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testRangeIntervalFrameDateWithTimeUnit() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.HOUR)),
                FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), dateOrderKeyList, windowFrame);
        String errorMsg = "only supports YEAR/MONTH/DAY time units, but got HOUR";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testRowsWithIntervalOffset() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.ROWS,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.DAY)),
                FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), tsOrderKeyList, windowFrame);
        String errorMsg = "WindowFrame with ROWS cannot use INTERVAL offset";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testNegativeIntervalOffset() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(-1), Interval.TimeUnit.DAY)),
                FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), tsOrderKeyList, windowFrame);
        String errorMsg = "must not be negative";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testTooLargeIntervalOffset() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new BigIntLiteral(2147483648L), Interval.TimeUnit.DAY)),
                FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), tsOrderKeyList, windowFrame);
        String errorMsg = "is too large";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testUnsupportedIntervalUnit() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.WEEK)),
                FrameBoundary.newCurrentRowBoundary());
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), tsOrderKeyList, windowFrame);
        String errorMsg = "Unsupported time unit in WindowFrame INTERVAL offset";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testMixedNumericAndIntervalOffset() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new IntegerLiteral(3)),
                FrameBoundary.newFollowingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.DAY)));
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), tsOrderKeyList, windowFrame);
        String errorMsg = "but got numeric offset";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testInvertedSameUnitPreceding() {
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.DAY)),
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(2), Interval.TimeUnit.DAY)));
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), tsOrderKeyList, windowFrame);
        String errorMsg = "leftBoundOffset >= rightBoundOffset";
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    @Test
    public void testCrossUnitSameSideBoundaries() {
        // both PRECEDING with different time units cannot be ordered
        WindowFrame windowFrame = new WindowFrame(FrameUnitsType.RANGE,
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.DAY)),
                FrameBoundary.newPrecedingBoundary(new Interval(new IntegerLiteral(1), Interval.TimeUnit.MONTH)));
        WindowExpression window = new WindowExpression(new Sum(eventVal), ImmutableList.of(), tsOrderKeyList, windowFrame);
        forCheckWindowFrameBeforeFunc(window, "requires the same time unit");
    }

    @Test
    public void testFirstValueRewrite() {
        age = rStudent.getOutput().get(3).toSlot();
        WindowExpression window = new WindowExpression(new FirstValue(age, BooleanLiteral.FALSE), partitionKeyList, orderKeyList);
        Alias windowAlias = new Alias(window, window.toSql());
        WindowExpression windowLastValue = new WindowExpression(new LastValue(age, BooleanLiteral.FALSE), partitionKeyList, orderKeyList);
        Alias windowLastValueAlias = new Alias(windowLastValue, windowLastValue.toSql());
        List<NamedExpression> outputExpressions = Lists.newArrayList(windowAlias, windowLastValueAlias);
        Plan root = new LogicalWindow<>(outputExpressions, rStudent);

        PlanChecker.from(MemoTestUtils.createConnectContext(), root)
                .applyTopDown(new ExtractAndNormalizeWindowExpression())
                .applyTopDown(new CheckAndStandardizeWindowFunctionAndFrame())
                .matches(
                        logicalWindow()
                                .when(logicalWindow -> {
                                    WindowExpression newWindowFirstValue = (WindowExpression) logicalWindow.getWindowExpressions().get(0).child(0);
                                    WindowExpression newWindowLastValue = (WindowExpression) logicalWindow.getWindowExpressions().get(0).child(0);
                                    return newWindowFirstValue.getFunction().arity() == 1 && newWindowLastValue.getFunction().arity() == 1;
                                })
                );
    }

    @ParameterizedTest
    @ValueSource(strings = {"2147483648", "9223372036854775805", "9223372036854775806",
            "9223372036854775807", "9223372036854775808"})
    public void testRowsOffsetOverMaxIntIsRejected(String offset) {
        for (WindowFrame frame : rowsFrames(new LargeIntLiteral(new BigInteger(offset)))) {
            WindowExpression window = new WindowExpression(new Sum(age), partitionKeyList, orderKeyList, frame);
            forCheckWindowFrameBeforeFunc(window,
                    "BoundOffset of ROWS WindowFrame must not exceed 2147483647");
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 2147483646L, Integer.MAX_VALUE})
    public void testValidRowsOffsetIsAccepted(long offset) {
        for (WindowFrame frame : rowsFrames(new BigIntLiteral(offset))) {
            WindowExpression window = new WindowExpression(new Sum(age), partitionKeyList, orderKeyList, frame);
            WindowFunctionChecker checker = new WindowFunctionChecker(window);
            Assertions.assertDoesNotThrow(checker::checkWindowBeforeFunc);
            WindowFrame expected = frame.getRightBoundary().isNull()
                    ? frame.withRightBoundary(FrameBoundary.newCurrentRowBoundary()) : frame;
            Assertions.assertEquals(expected, checker.getWindow().getWindowFrame().get());
            Assertions.assertDoesNotThrow(checker::checkWindowFunction);
            Assertions.assertDoesNotThrow(checker::checkWindowAfterFunc);
        }
    }

    private List<WindowFrame> rowsFrames(Expression offset) {
        return ImmutableList.of(
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newPrecedingBoundary(),
                        FrameBoundary.newFollowingBoundary(offset)),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newCurrentRowBoundary(),
                        FrameBoundary.newFollowingBoundary(offset)),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newFollowingBoundary(offset),
                        FrameBoundary.newFollowingBoundary(offset)),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newFollowingBoundary(offset),
                        FrameBoundary.newFollowingBoundary()),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newPrecedingBoundary(offset),
                        FrameBoundary.newCurrentRowBoundary()),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newPrecedingBoundary(),
                        FrameBoundary.newPrecedingBoundary(offset)),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newPrecedingBoundary(offset),
                        FrameBoundary.newFollowingBoundary(offset)),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newPrecedingBoundary(offset),
                        FrameBoundary.newFollowingBoundary()),
                new WindowFrame(FrameUnitsType.ROWS, FrameBoundary.newPrecedingBoundary(offset)));
    }

    private void forCheckWindowFrameBeforeFunc(WindowFrame windowFrame, String errorMsg) {
        WindowExpression window = new WindowExpression(new Rank(), partitionKeyList, orderKeyList, windowFrame);
        forCheckWindowFrameBeforeFunc(window, errorMsg);
    }

    private void forCheckWindowFrameBeforeFunc(WindowExpression window, String errorMsg) {
        Alias windowAlias = new Alias(window, window.toSql());
        List<NamedExpression> outputExpressions = Lists.newArrayList(windowAlias);
        Plan root = new LogicalWindow<>(outputExpressions, rStudent);

        Exception exception = Assertions.assertThrows(Exception.class, () -> {
            PlanChecker.from(MemoTestUtils.createConnectContext(), root)
                    .applyTopDown(new ExtractAndNormalizeWindowExpression())
                    .applyTopDown(new CheckAndStandardizeWindowFunctionAndFrame());
        }, "Not throw expected exception.");
        Assertions.assertTrue(exception.getMessage().contains(errorMsg));
    }
}
