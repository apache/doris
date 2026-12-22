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

package org.apache.doris.catalog;

import org.apache.doris.analysis.FunctionName;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.thrift.TFunction;
import org.apache.doris.thrift.TFunctionBinaryType;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

public class FunctionArrowTimeTest {
    @Test
    void testPythonArrowTimeProtocolFlag() {
        Type datetime = ScalarType.createDatetimeV2Type(6);
        Type[] args = {datetime};
        ScalarFunction scalar = ScalarFunction.createUdf(TFunctionBinaryType.PYTHON_UDF,
                new FunctionName("db1", "python_scalar"), args, datetime,
                false, null, "evaluate", null, null);
        ScalarFunction table = ScalarFunction.createUdf(TFunctionBinaryType.PYTHON_UDF,
                new FunctionName("db1", "python_table"), args, datetime,
                false, null, "evaluate", null, null);
        table.setUDTFunction(true);
        AggregateFunction aggregate = new AggregateFunction(new FunctionName("db1", "python_aggregate"),
                Arrays.asList(args), datetime, datetime, null,
                "accumulate", "init", null, "merge", null, null, "finish");
        aggregate.setBinaryType(TFunctionBinaryType.PYTHON_UDF);
        for (Function fn : new Function[] {scalar, table, aggregate}) {
            fn.setRuntimeVersion("3.12.11");
            TFunction result = fn.toThrift(datetime, args, new Boolean[] {true});
            Assertions.assertTrue(result.isSetEnablePythonUdfArrowTimeV2());
            Assertions.assertTrue(result.isEnablePythonUdfArrowTimeV2());
        }
        scalar.setBinaryType(TFunctionBinaryType.JAVA_UDF);
        TFunction javaFunction = scalar.toThrift(datetime, args, new Boolean[] {true});
        Assertions.assertTrue(javaFunction.isSetEnablePythonUdfArrowTimeV2());
        Assertions.assertTrue(javaFunction.isEnablePythonUdfArrowTimeV2());
    }

    @Test
    void testPoolSizeSurvivesCopyAndThrift() {
        ScalarFunction fn = ScalarFunction.createUdf(TFunctionBinaryType.PYTHON_UDF,
                new FunctionName("db1", "python_fn"), new Type[]{Type.INT}, Type.INT,
                false, null, "evaluate", null, null);
        Assertions.assertEquals(3, fn.getPoolSize());
        fn.setPoolSize(2);
        ScalarFunction copy = new ScalarFunction(fn);
        Assertions.assertEquals(2, copy.getPoolSize());
        ScalarFunction restored = GsonUtils.GSON.fromJson(GsonUtils.GSON.toJson(fn), ScalarFunction.class);
        Assertions.assertEquals(2, restored.getPoolSize());
        TFunction result = copy.toThrift(Type.INT, new Type[]{Type.INT}, new Boolean[]{true});
        Assertions.assertEquals(2, result.getPoolSize());
    }

    @Test
    void testAutoSuspendSurvivesCopySerializationAndThrift() {
        ScalarFunction scalar = ScalarFunction.createUdf(TFunctionBinaryType.PYTHON_UDF,
                new FunctionName("db1", "python_fn"), new Type[]{Type.INT}, Type.INT,
                false, null, "evaluate", null, null);
        AggregateFunction aggregate = new AggregateFunction(
                new FunctionName("db1", "python_agg"), new Type[]{Type.INT}, Type.INT, false,
                Type.INT, null, "init", "update", "merge", null, null, null, null);
        aggregate.setBinaryType(TFunctionBinaryType.PYTHON_UDF);
        for (Function fn : new Function[]{scalar, aggregate}) {
            Assertions.assertEquals(14400, fn.getAutoSuspend());
            Assertions.assertEquals(14400, new TFunction().getAutoSuspend());
            JsonObject oldJson = GsonUtils.GSON.toJsonTree(fn).getAsJsonObject();
            oldJson.remove("as");
            Function oldRestored = GsonUtils.GSON.fromJson(oldJson, fn.getClass());
            Assertions.assertEquals(14400, oldRestored.getAutoSuspend());
            for (long value : new long[]{-1, 0, 30, 14400, Long.MAX_VALUE}) {
                fn.setAutoSuspend(value);
                Function copy = fn.clone();
                Assertions.assertEquals(value, copy.getAutoSuspend());
                JsonObject json = GsonUtils.GSON.toJsonTree(fn).getAsJsonObject();
                Assertions.assertEquals(value, json.get("as").getAsLong());
                Function restored = GsonUtils.GSON.fromJson(json, fn.getClass());
                Assertions.assertEquals(value, restored.getAutoSuspend());
                TFunction thrift = copy.toThrift(Type.INT, new Type[]{Type.INT}, new Boolean[]{true});
                Assertions.assertTrue(thrift.isSetAutoSuspend());
                Assertions.assertEquals(value, thrift.getAutoSuspend());
            }
        }
    }
}
