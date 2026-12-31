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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.DorisConnectorException;

import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class DeltaLakeGenerationExpressionsTest {
    private static final StructType SCHEMA = new StructType().add("x", IntegerType.INTEGER)
            .add("a", ByteType.BYTE).add("b", ShortType.SHORT).add("y", LongType.LONG)
            .add("1E0", new DecimalType(1, 0)).add("d", DateType.DATE).add("a||b", StringType.STRING);

    private static String create(DataType type, String sql) {
        return DeltaLakeGenerationExpressions.fromDdl(SCHEMA, new StructField("g", type, true), sql);
    }

    private static String write(DataType type, String sql) {
        return DeltaLakeGenerationExpressions.forWrite(SCHEMA, new StructField("g", type, true,
                FieldMetadata.builder().putString(DeltaLakeWriteRules.GENERATION, sql).build()));
    }

    @Test
    void separatesStringDialectsAndIdentifiers() {
        String doris = "`a||b` = 'O''Brien' OR `a||b` = 'a\\\\b'";
        String spark = "`a||b` = 'O\\'Brien' OR `a||b` = 'a\\\\b'";
        Assertions.assertEquals(spark, create(BooleanType.BOOLEAN, doris));
        Assertions.assertEquals(doris, write(BooleanType.BOOLEAN, spark));
        Assertions.assertEquals("'a||b'", write(StringType.STRING, "'a||b' /* || */"));
        for (String sql : List.of("'a''b'", "'a' 'b'", "'a' /* comment */ 'b'", "'a' || 'b'",
                "\"x\"", "'\\" + "012'", "CAST(9007199254740993E0 AS BIGINT)", "-x",
                "'a' && 'b'", "'bad", "`bad", "x /*", "sleep(x)", "length(x)", "try_cast(x AS INT)")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> write(StringType.STRING, sql), sql);
        }
    }

    @Test
    void rejectsImplicitStringNumberComparisonsInGeneratedExpressions() {
        for (String sql : List.of("`a||b` > x", "y < '1'", "`a||b` <= `1E0`")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> create(BooleanType.BOOLEAN, sql), sql);
            Assertions.assertThrows(DorisConnectorException.class, () -> write(BooleanType.BOOLEAN, sql), sql);
        }
    }

    @Test
    void continuedSparkCommentCannotChangeAnEnforcedPredicate() {
        String sql = "x > 0 -- note\\\nOR true\nAND y > 0";
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeGenerationExpressions.checkForWrite(SCHEMA, sql));
        Assertions.assertThrows(DorisConnectorException.class, () -> write(BooleanType.BOOLEAN, sql));
    }

    @Test
    void comparisonsMustFitTheCommonDecimalPrecision() {
        StructType schema = new StructType().add("x", new DecimalType(38, 6))
                .add("y", new DecimalType(38, 0)).add("z", new DecimalType(32, 0));
        for (String sql : List.of("x > (y)", "y = x", "y < 1.1", "x > CAST(1 AS DECIMAL(38, 0))")) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeGenerationExpressions.checkForWrite(schema, sql), sql);
            Assertions.assertThrows(DorisConnectorException.class, () -> DeltaLakeGenerationExpressions.fromDdl(
                    schema, new StructField("g", BooleanType.BOOLEAN, true), sql), sql);
        }
        Assertions.assertEquals("x > z", DeltaLakeGenerationExpressions.checkForWrite(schema, "x > z"));
        Assertions.assertEquals("x > 0", DeltaLakeGenerationExpressions.checkForWrite(schema, "x > 0"));
    }

    @Test
    void restoresLiteralAndResultTypes() {
        Assertions.assertEquals("CAST(1 AS DECIMAL(1,0))", create(new DecimalType(1, 0), "1"));
        Assertions.assertEquals("CAST(-12.30 AS DECIMAL(4,2))", create(new DecimalType(4, 2), "-12.30"));
        Assertions.assertEquals("`1E0`", create(new DecimalType(1, 0), "`1E0`"));
        Assertions.assertEquals("CAST((x) AS BIGINT)", create(LongType.LONG, "x"));
        Assertions.assertEquals("CAST((y) AS INT)", create(IntegerType.INTEGER, "y"));
        Assertions.assertEquals("x IS NULL", create(BooleanType.BOOLEAN, "x IS NULL"));
        for (String name : List.of("year", "month", "day", "dayofmonth")) {
            String sql = create(IntegerType.INTEGER, name + "(d)");
            Assertions.assertEquals(sql, write(IntegerType.INTEGER, sql));
        }
    }

    @Test
    void checksTheOperationWidthBeforeTheResultCast() {
        for (String sql : List.of("CAST(x AS BIGINT) * 2", "CAST(a AS BIGINT) + CAST(b AS BIGINT)",
                "CAST(-2147483648 AS BIGINT) - x", "2147483647 * CAST(x AS BIGINT)")) {
            String stored = create(LongType.LONG, sql);
            Assertions.assertEquals(stored, write(LongType.LONG, stored));
        }
        for (String sql : List.of("x * 2", "CAST((x * 2) AS BIGINT)", "y + 1", "x * 2147483648",
                "CAST(y AS BIGINT) * 2", "(x * 2) - x", "CAST(x AS BIGINT) * 2 + x")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> create(LongType.LONG, sql), sql);
            Assertions.assertThrows(DorisConnectorException.class, () -> write(LongType.LONG, sql), sql);
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> write(BooleanType.BOOLEAN, "x * 2 > 0"));
        Assertions.assertEquals("x * 2", write(IntegerType.INTEGER, "x * 2"));
    }
}
