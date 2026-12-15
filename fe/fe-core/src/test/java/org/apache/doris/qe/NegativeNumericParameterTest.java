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

import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.io.Text;
import org.apache.doris.persist.GlobalVarPersistInfo;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.lang.reflect.Field;
import java.util.List;
import java.util.Map;

public class NegativeNumericParameterTest {
    @Test
    public void testRejectNegativeSessionParameters() {
        // SET is sufficient. No table, rows, query execution, or large allocation is needed.
        // Each name has a consumer that requires a count, size, ratio, or elapsed time.
        SessionVariable session = new SessionVariable();
        for (String name : new String[] {
                SessionVariable.LOCAL_EXCHANGE_FREE_BLOCKS_LIMIT,
                SessionVariable.SPILL_STREAMING_AGG_MEM_LIMIT,
                SessionVariable.MAX_SCAN_MEM_RATIO,
                SessionVariable.DATA_QUEUE_MAX_BLOCKS,
                SessionVariable.PARTITION_TOPN_MAX_PARTITIONS,
                SessionVariable.PARTITION_TOPN_PER_PARTITION_ROWS,
                SessionVariable.CTE_MAX_RECURSION_DEPTH,
                SessionVariable.QUERY_CACHE_ENTRY_MAX_BYTES,
                SessionVariable.QUERY_CACHE_ENTRY_MAX_ROWS,
                SessionVariable.RUNTIME_FILTER_WAIT_TIME_MS,
                SessionVariable.MAX_INITIAL_FILE_SPLIT_SIZE,
                SessionVariable.MAX_FILE_SPLIT_SIZE,
                SessionVariable.RUNTIME_BLOOM_FILTER_SIZE,
                SessionVariable.RUNTIME_BLOOM_FILTER_MIN_SIZE,
                SessionVariable.RUNTIME_BLOOM_FILTER_MAX_SIZE,
                SessionVariable.INVERTED_INDEX_MAX_EXPANSIONS,
                SessionVariable.PARALLEL_SCAN_MIN_ROWS_PER_SCANNER,
                SessionVariable.SCAN_QUEUE_MEM_LIMIT,
                SessionVariable.SPILL_MIN_REVOCABLE_MEM,
                SessionVariable.SPILL_BUFFER_SIZE_BYTES,
                SessionVariable.SPILL_AGGREGATION_PARTITION_COUNT,
                SessionVariable.LOW_MEMORY_MODE_BUFFER_LIMIT,
                SessionVariable.SPILL_HASH_JOIN_PARTITION_COUNT,
                SessionVariable.SPILL_REPARTITION_MAX_DEPTH,
                SessionVariable.SPILL_JOIN_BUILD_SINK_MEM_LIMIT_BYTES,
                SessionVariable.SPILL_AGGREGATION_SINK_MEM_LIMIT_BYTES,
                SessionVariable.SPILL_SORT_SINK_MEM_LIMIT_BYTES,
                SessionVariable.SPILL_ANALYTIC_SINK_MEM_LIMIT_BYTES,
                SessionVariable.SPILL_SORT_MERGE_MEM_LIMIT_BYTES,
                SessionVariable.MAX_FETCH_REMOTE_TABLET_COUNT,
                SessionVariable.FETCH_REMOTE_SCHEMA_TIMEOUT_SECONDS,
                SessionVariable.HOT_VALUE_COLLECT_COUNT}) {
            DdlException error = Assertions.assertThrows(DdlException.class,
                    () -> set(session, SetType.SESSION, name, "-1"), name);
            Assertions.assertTrue(error.getMessage().contains("must be"), error.getMessage());
        }
    }

    @Test
    public void testRejectNegativeGlobalParametersBeforePersistence() {
        SessionVariable session = new SessionVariable();
        // Rejection must not require an edit log or change the shared global value.
        for (String name : new String[] {GlobalVariable.AUDIT_PLUGIN_MAX_BATCH_BYTES,
                GlobalVariable.AUDIT_PLUGIN_MAX_BATCH_INTERVAL_SEC, GlobalVariable.AUDIT_PLUGIN_MAX_SQL_LENGTH,
                GlobalVariable.AUDIT_PLUGIN_MAX_INSERT_STMT_LENGTH, GlobalVariable.PARTITION_ANALYZE_BATCH_SIZE,
                GlobalVariable.HUGE_PARTITION_LOWER_BOUND_ROWS, SessionVariable.HUGE_TABLE_DEFAULT_SAMPLE_ROWS}) {
            Assertions.assertThrows(DdlException.class, () -> set(session, SetType.GLOBAL, name, "-1"), name);
        }
        for (String value : new String[] {"-2", "0"}) {
            Assertions.assertThrows(DdlException.class,
                    () -> set(session, SetType.GLOBAL, GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, value));
        }
        // -1 requests the existing stream-load default; do not reject this sentinel.
        Assertions.assertDoesNotThrow(() -> GlobalVariable.checkAuditPluginLoadTimeout("-1"));
    }

    @Test
    public void testPositiveCountsRejectZeroAndAuditTimeoutKeepsItsUpperBound() {
        SessionVariable session = new SessionVariable();
        // These counts require at least one item. Rejection happens before global persistence.
        Assertions.assertThrows(DdlException.class,
                () -> set(session, SetType.SESSION, SessionVariable.RUNTIME_BLOOM_FILTER_SIZE, "0"));
        for (String name : new String[] {GlobalVariable.PARTITION_ANALYZE_BATCH_SIZE,
                SessionVariable.HUGE_TABLE_DEFAULT_SAMPLE_ROWS}) {
            Assertions.assertThrows(DdlException.class, () -> set(session, SetType.GLOBAL, name, "0"));
        }
        int originalMaximum = Config.max_stream_load_timeout_second;
        try {
            Config.max_stream_load_timeout_second = 600;
            Assertions.assertDoesNotThrow(() -> GlobalVariable.checkAuditPluginLoadTimeout("600"));
            Assertions.assertThrows(DdlException.class,
                    () -> set(session, SetType.GLOBAL, GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, "601"));
        } finally {
            Config.max_stream_load_timeout_second = originalMaximum;
        }
    }

    @Test
    public void testScanRatioBoundsKeepOriginalValue() throws Exception {
        SessionVariable session = new SessionVariable();
        set(session, SetType.SESSION, SessionVariable.MAX_SCAN_MEM_RATIO, "1");
        for (String value : new String[] {"-0.1", "1.1", "NaN", "1e309"}) {
            Assertions.assertThrows(DdlException.class,
                    () -> set(session, SetType.SESSION, SessionVariable.MAX_SCAN_MEM_RATIO, value));
            Assertions.assertEquals(1.0, session.maxScanMemRatio);
        }
    }

    @Test
    public void testFollowerKeepsReplayedGlobalValue() throws Exception {
        int original = GlobalVariable.auditPluginLoadTimeoutS;
        int originalMaximum = Config.max_stream_load_timeout_second;
        try {
            // The leader can have a different local limit. Its synchronized journal is authoritative.
            GlobalVariable.auditPluginLoadTimeoutS = 300000;
            Config.max_stream_load_timeout_second = 259200;
            SessionVariable session = new SessionVariable();
            VariableMgr.setVarForNonMasterFE(session, new SetVar(SetType.SESSION,
                    GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, new StringLiteral("300000")));
            Assertions.assertEquals(300000, GlobalVariable.auditPluginLoadTimeoutS);
            // A successful compound SET callback must apply its ordered assignments without local revalidation.
            GlobalVariable.auditPluginLoadTimeoutS = 60;
            VariableMgr.setVarForNonMasterFE(session, new SetVar(SetType.SESSION,
                    GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, new StringLiteral("300000")), true);
            Assertions.assertEquals(300000, GlobalVariable.auditPluginLoadTimeoutS);
            // A rejected request has no new journal entry. It must not overwrite the last valid value.
            VariableMgr.setVarForNonMasterFE(session, new SetVar(SetType.SESSION,
                    GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, new StringLiteral("-2")));
            Assertions.assertEquals(300000, GlobalVariable.auditPluginLoadTimeoutS);
        } finally {
            GlobalVariable.auditPluginLoadTimeoutS = original;
            Config.max_stream_load_timeout_second = originalMaximum;
        }
    }

    @Test
    public void testZeroAndNegativeSentinels() throws Exception {
        SessionVariable session = new SessionVariable();
        set(session, SetType.SESSION, SessionVariable.LOCAL_EXCHANGE_FREE_BLOCKS_LIMIT, "0");
        set(session, SetType.SESSION, SessionVariable.DATA_QUEUE_MAX_BLOCKS, "0");
        set(session, SetType.SESSION, SessionVariable.RUNTIME_BLOOM_FILTER_MIN_SIZE, "0");
        set(session, SetType.SESSION, SessionVariable.MAX_SCANNERS_CONCURRENCY, "-1");
        set(session, SetType.SESSION, SessionVariable.FILE_CACHE_QUERY_LIMIT_BYTES, "-2");
        // A full forwarded map contains legitimate defaults, including negative sentinels.
        Assertions.assertDoesNotThrow(() -> new SessionVariable()
                .setForwardedSessionVariables(session.getForwardVariables()));
    }

    @Test
    public void testForwardedNegativeValueIsReported() {
        SessionVariable session = new SessionVariable();
        // A request from an older FE must fail before it can execute with a negative count.
        Assertions.assertThrows(IllegalArgumentException.class,
                () -> session.setForwardedSessionVariables(Map.of("data_queue_max_blocks", "-1")));
    }

    @Test
    public void testMalformedNumericInputsUseTypeErrors() {
        SessionVariable session = new SessionVariable();
        Map<String, String> original = session.getForwardVariables();
        int originalTimeout = GlobalVariable.auditPluginLoadTimeoutS;
        for (String value : new String[] {"%s", "%", "abc", "1.5", "-1.5", "9223372036854775808"}) {
            DdlException error = Assertions.assertThrows(DdlException.class,
                    () -> set(session, SetType.SESSION, SessionVariable.DATA_QUEUE_MAX_BLOCKS, value));
            Assertions.assertEquals(ErrorCode.ERR_WRONG_TYPE_FOR_VAR, error.getMysqlErrorCode(), value);
            Assertions.assertTrue(error.getMessage().contains(SessionVariable.DATA_QUEUE_MAX_BLOCKS));
            error = Assertions.assertThrows(DdlException.class,
                    () -> set(session, SetType.GLOBAL, GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, value));
            Assertions.assertEquals(ErrorCode.ERR_WRONG_TYPE_FOR_VAR, error.getMysqlErrorCode(), value);
            Assertions.assertTrue(error.getMessage().contains(GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT));
            Assertions.assertEquals(original, session.getForwardVariables());
            Assertions.assertEquals(originalTimeout, GlobalVariable.auditPluginLoadTimeoutS);
        }
    }

    @Test
    public void testOverflowUsesTheTargetIntegerType() throws Exception {
        SessionVariable session = new SessionVariable();
        set(session, SetType.SESSION, SessionVariable.DATA_QUEUE_MAX_BLOCKS, "2147483648");
        Assertions.assertEquals(2147483648L, session.dataQueueMaxBlocks);
        DdlException error = Assertions.assertThrows(DdlException.class,
                () -> set(session, SetType.SESSION, SessionVariable.SPILL_AGGREGATION_PARTITION_COUNT, "2147483648"));
        Assertions.assertEquals(ErrorCode.ERR_WRONG_TYPE_FOR_VAR, error.getMysqlErrorCode());
        error = Assertions.assertThrows(DdlException.class,
                () -> set(session, SetType.GLOBAL, GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, "2147483648"));
        Assertions.assertEquals(ErrorCode.ERR_WRONG_TYPE_FOR_VAR, error.getMysqlErrorCode());
    }

    @Test
    public void testNumericRangeErrorsUseVariableErrorCode() {
        SessionVariable session = new SessionVariable();
        for (String value : new String[] {"-1", "1.1", "NaN", "Infinity", "1e309"}) {
            DdlException error = Assertions.assertThrows(DdlException.class,
                    () -> set(session, SetType.SESSION, SessionVariable.MAX_SCAN_MEM_RATIO, value));
            Assertions.assertEquals(ErrorCode.ERR_WRONG_VALUE_FOR_VAR, error.getMysqlErrorCode(), value);
            Assertions.assertTrue(error.getMessage().contains(SessionVariable.MAX_SCAN_MEM_RATIO));
        }
    }

    @Test
    public void testBoundedVariableConvertsBeforeCheckingBounds() throws Exception {
        String name = SessionVariable.DATA_QUEUE_MAX_BLOCKS;
        VariableVarConverterI original = VariableVarConverters.converters.put(name, new VariableVarConverterI() {
            @Override
            public Long encode(String value) {
                return value.equals("five") ? 5L : Long.parseLong(value);
            }

            @Override
            public String decode(Long value) {
                return value.toString();
            }
        });
        try {
            SessionVariable session = new SessionVariable();
            set(session, SetType.SESSION, name, "five");
            Assertions.assertEquals("5", session.getForwardVariables().get(name));
        } finally {
            if (original == null) {
                VariableVarConverters.converters.remove(name);
            } else {
                VariableVarConverters.converters.put(name, original);
            }
        }
    }

    @Test
    public void testForwardedParseErrorsNameTheVariable() {
        for (String name : new String[] {SessionVariable.DATA_QUEUE_MAX_BLOCKS, SessionVariable.QUERY_TIMEOUT}) {
            SessionVariable session = new SessionVariable();
            for (String value : new String[] {"1.5", "%s"}) {
                IllegalArgumentException error = Assertions.assertThrows(IllegalArgumentException.class,
                        () -> session.setForwardedSessionVariables(Map.of(name, value)));
                Assertions.assertTrue(error.getMessage().contains(name), error.getMessage());
            }
        }
    }

    @Test
    public void testForwardedValidationDoesNotPartiallyChangeSession() {
        SessionVariable session = new SessionVariable();
        Map<String, String> original = session.getForwardVariables();
        for (Map<String, String> values : List.of(
                Map.of(SessionVariable.MAX_SCAN_MEM_RATIO, "0.7", SessionVariable.DATA_QUEUE_MAX_BLOCKS, "-1"),
                Map.of(SessionVariable.MAX_SCAN_MEM_RATIO, "0.7", SessionVariable.DATA_QUEUE_MAX_BLOCKS, "1.5"),
                Map.of(SessionVariable.MAX_SCAN_MEM_RATIO, "0.7", "force_eager_agg_hint", "invalid"))) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> session.setForwardedSessionVariables(values));
            Assertions.assertEquals(original, session.getForwardVariables());
            Assertions.assertTrue(session.getForceEagerAggHintMap().isEmpty());
        }
    }

    public static class LowerBoundOnlyVariables {
        @VarAttrDef.VarAttr(name = "lower_bounded_double", minValue = "0")
        public double doubleValue;

        @VarAttrDef.VarAttr(name = "lower_bounded_float", minValue = "0")
        public float floatValue;
    }

    @Test
    public void testLowerBoundOnlyRejectsFloatingPointOverflow() throws Exception {
        for (Field field : LowerBoundOnlyVariables.class.getDeclaredFields()) {
            for (String value : new String[] {"NaN", "Infinity", "1e309"}) {
                DdlException error = Assertions.assertThrows(DdlException.class,
                        () -> VariableMgr.parseAndCheckValue(field, value));
                Assertions.assertEquals(ErrorCode.ERR_WRONG_VALUE_FOR_VAR, error.getMysqlErrorCode());
                Assertions.assertTrue(
                        error.getMessage().contains(field.getAnnotation(VarAttrDef.VarAttr.class).name()));
            }
            Assertions.assertEquals(0.5, ((Number) VariableMgr.parseAndCheckValue(field, "0.5")).doubleValue());
        }
    }

    @Test
    public void testAuditTimeoutReplaySkipsStatementChecker() throws Exception {
        int original = GlobalVariable.auditPluginLoadTimeoutS;
        int originalMaximum = Config.max_stream_load_timeout_second;
        try {
            Config.max_stream_load_timeout_second = 600;
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            Text.writeString(new DataOutputStream(bytes), "{\"audit_plugin_load_timeout\":601}");
            GlobalVarPersistInfo info = GlobalVarPersistInfo.read(
                    new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            VariableMgr.replayGlobalVariableV2(info, false);
            Assertions.assertEquals(601, GlobalVariable.auditPluginLoadTimeoutS);
            DdlException error = Assertions.assertThrows(DdlException.class,
                    () -> set(new SessionVariable(), SetType.GLOBAL, GlobalVariable.AUDIT_PLUGIN_LOAD_TIMEOUT, "601"));
            Assertions.assertEquals(ErrorCode.ERR_WRONG_VALUE_FOR_VAR, error.getMysqlErrorCode());
            Assertions.assertEquals(601, GlobalVariable.auditPluginLoadTimeoutS);
        } finally {
            GlobalVariable.auditPluginLoadTimeoutS = original;
            Config.max_stream_load_timeout_second = originalMaximum;
        }
    }

    private static void set(SessionVariable session, SetType type, String name, String value) throws DdlException {
        VariableMgr.setVar(session, new SetVar(type, name, new StringLiteral(value)));
    }
}
