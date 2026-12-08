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

package org.apache.doris.qe;

import org.apache.doris.cloud.rpc.VersionReadDeadline;
import org.apache.doris.common.Config;
import org.apache.doris.common.util.TimeUtils;
import org.apache.doris.nereids.trees.plans.distribute.PipelineDistributedPlan;
import org.apache.doris.thrift.TQueryGlobals;
import org.apache.doris.thrift.TQueryOptions;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.time.Instant;
import java.util.List;

class CoordinatorContextTest {
    @Test
    void testInternalReadDeadlineSurvivesPlanningAndScopeExit() {
        long deadline = System.currentTimeMillis() + 100;
        TQueryOptions options = new TQueryOptions();
        options.setExecutionTimeout(1);
        PipelineDistributedPlan plan = Mockito.mock(PipelineDistributedPlan.class, Mockito.RETURNS_DEEP_STUBS);
        CoordinatorContext context = VersionReadDeadline.withReadDeadline(deadline,
                () -> new CoordinatorContext(Mockito.mock(Coordinator.class), new ConnectContext(),
                        List.of(plan), List.of(), List.of(), List.of(), List.of(), null, null, options, null));
        // The lazy dispatch and receiver deadline is evaluated after the thread-local scope exits.
        Assertions.assertEquals(Long.MAX_VALUE, VersionReadDeadline.currentReadDeadline());
        Assertions.assertEquals(deadline, context.timeoutDeadline.get());
    }

    @Test
    void testSetQueryGlobalsCurrentTimeUsesOneClockSample() {
        Instant currentTime = Instant.ofEpochSecond(1_704_067_201L, 987_654_321L);
        TQueryGlobals queryGlobals = new TQueryGlobals();

        CoordinatorContext.setQueryGlobalsCurrentTime(queryGlobals, currentTime);

        Assertions.assertEquals(TimeUtils.getDatetimeFormatWithTimeZone().format(currentTime),
                queryGlobals.getNowString());
        Assertions.assertEquals(currentTime.toEpochMilli(), queryGlobals.getTimestampMs());
        Assertions.assertEquals(currentTime.getNano(), queryGlobals.getNanoSeconds());
    }

    @Test
    void testRefreshQueryGlobalsUsesStatementStartTime() {
        Instant statementStart = Instant.ofEpochSecond(1_704_067_201L, 987_654_321L);
        ConnectContext context = new ConnectContext() {
            @Override
            public Instant getStartTimeInstant() {
                return statementStart;
            }
        };
        context.getSessionVariable().setTimeZone("UTC");
        TQueryGlobals queryGlobals = new TQueryGlobals();

        CoordinatorContext.refreshQueryGlobals(queryGlobals, context);

        Assertions.assertEquals(TimeUtils.getDatetimeFormatWithTimeZone().format(statementStart),
                queryGlobals.getNowString());
        Assertions.assertEquals(statementStart.toEpochMilli(), queryGlobals.getTimestampMs());
        Assertions.assertEquals(statementStart.getNano(), queryGlobals.getNanoSeconds());
    }

    // A job of a frontend daemon has no session: its query globals must still be what a backend
    // can decode (now_string is a required field) and carry a time zone.
    @Test
    void testQueryGlobalsWithoutSessionAreComplete() {
        TQueryGlobals queryGlobals = CoordinatorContext.createQueryGlobalsWithoutSession();

        Assertions.assertTrue(queryGlobals.isSetNowString());
        Assertions.assertTrue(queryGlobals.isSetTimestampMs());
        Assertions.assertTrue(queryGlobals.isSetTimeZone());
        Assertions.assertNotEquals("CST", queryGlobals.getTimeZone());
        Assertions.assertFalse(queryGlobals.isLoadZeroTolerance());
    }

    // A backend resolves the time zone against its tz database, which has no Java short IDs: it ran a query or a
    // load under JST in the wrong zone, and a Java writer failed on ZoneId.of("JST"). MUTATION: setting the name
    // as the session or the load gives it -> red.
    @Test
    void testQueryGlobalsCarryCanonicalTimeZones() {
        ConnectContext context = new ConnectContext();
        context.getSessionVariable().setTimeZone("JST");
        TQueryGlobals queryGlobals = new TQueryGlobals();
        CoordinatorContext.refreshQueryGlobals(queryGlobals, context);
        Assertions.assertEquals("Asia/Tokyo", queryGlobals.getTimeZone());

        context.getSessionVariable().setTimeZone("CST");
        CoordinatorContext.refreshQueryGlobals(queryGlobals, context);
        Assertions.assertEquals("Asia/Shanghai", queryGlobals.getTimeZone());

        TQueryGlobals loadGlobals = new TQueryGlobals();
        CoordinatorContext.setQueryGlobalsForLoad(loadGlobals, "PST", false);
        Assertions.assertEquals("America/Los_Angeles", loadGlobals.getTimeZone());
    }

    @Test
    void testLoadQueryGlobalsSetNanoseconds() {
        TQueryGlobals queryGlobals = new TQueryGlobals();

        CoordinatorContext.setQueryGlobalsForLoad(queryGlobals, "UTC", true);

        Assertions.assertTrue(queryGlobals.isSetNanoSeconds());
        Assertions.assertEquals("UTC", queryGlobals.getTimeZone());
        Assertions.assertTrue(queryGlobals.isLoadZeroTolerance());
    }

    @Test
    void testQueryOptionsKeepPlanningBeExecVersion() {
        int planningBeExecVersion = Config.ALIGNED_EXTERNAL_TABLE_SINK_THRIFT_MIN_BE_EXEC_VERSION;
        int originalBeExecVersion = Config.be_exec_version;
        try {
            Config.be_exec_version = planningBeExecVersion - 1;

            TQueryOptions queryOptions = CoordinatorContext.initQueryOptions(
                    new ConnectContext(), planningBeExecVersion);

            Assertions.assertEquals(planningBeExecVersion, queryOptions.getBeExecVersion());
        } finally {
            Config.be_exec_version = originalBeExecVersion;
        }
    }
}
