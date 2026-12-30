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

import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.VariantType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class DeltaLakeColumnDefaultsTest {
    private static String translate(DataType type, String sql) {
        return DeltaLakeColumnDefaults.forWrite(new StructField("field", type, true,
                FieldMetadata.builder().putString("CURRENT_DEFAULT", sql).build()));
    }

    @Test
    void rendersValuesInsteadOfPassingRemoteSqlToTheParser() {
        Assertions.assertEquals("-42", translate(IntegerType.INTEGER, "'-42'"));
        Assertions.assertEquals("0.12", translate(new DecimalType(2, 2), "0.1200"));
        Assertions.assertEquals("0", translate(new DecimalType(2, 2), "0.00"));
        Assertions.assertEquals("CURRENT_DATE()", translate(DateType.DATE, "current_date"));
        Assertions.assertEquals("'2024-02-29'", translate(DateType.DATE, "DATE '2024-02-29'"));
        Assertions.assertEquals("NOW(6)", translate(TimestampNTZType.TIMESTAMP_NTZ, "current_timestamp()"));
        var clock = DeltaLakeColumnDefaults.set(new StructField("ts", TimestampNTZType.TIMESTAMP_NTZ, true),
                "CURRENT_TIMESTAMP(6)");
        Assertions.assertEquals("CURRENT_TIMESTAMP()", clock.getMetadata().getString("CURRENT_DEFAULT"));
        Assertions.assertEquals("NOW(6)", DeltaLakeColumnDefaults.forWrite(clock));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeColumnDefaults.fromDdl(clock, "CURRENT_TIMESTAMP(3)"));
        Assertions.assertEquals("'2024-01-01 00:00:00.123456'",
                translate(TimestampNTZType.TIMESTAMP_NTZ, "TIMESTAMP_NTZ '2024-01-01 00:00:00.123456'"));
        Assertions.assertEquals("NULL", translate(VariantType.VARIANT, "null"));
        Assertions.assertEquals("'NULL'", translate(StringType.STRING, "'NULL'"));
        StructField field = new StructField("s", StringType.STRING, true);
        Assertions.assertEquals("'O''Brien'",
                DeltaLakeColumnDefaults.forWrite(DeltaLakeColumnDefaults.set(field, "O'Brien")));
        Assertions.assertEquals("UNHEX('615C62')",
                DeltaLakeColumnDefaults.forWrite(DeltaLakeColumnDefaults.set(field, "a\\b")));
    }

    @Test
    void rejectsInvalidLiteralsAndUnsupportedExpressions() {
        for (String invalid : List.of("2147483648", "1 + 2", "other", "1; select 3", "NaN", "3.14")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> translate(IntegerType.INTEGER, invalid));
        }
        for (String invalid : List.of("uuid()", "'a' || 'b'", "'broken", "'bad\\'")) {
            Assertions.assertThrows(DorisConnectorException.class, () -> translate(StringType.STRING, invalid));
        }
        Assertions.assertThrows(DorisConnectorException.class, () -> translate(DateType.DATE, "'current_date'"));
        Assertions.assertThrows(DorisConnectorException.class, () -> translate(DateType.DATE, "'2025-02-29'"));
        Assertions.assertThrows(DorisConnectorException.class, () -> translate(new DecimalType(6, 3), "1000"));
        Assertions.assertThrows(DorisConnectorException.class, () -> translate(new DecimalType(3, 1), "0.12"));
        Assertions.assertThrows(DorisConnectorException.class, () -> translate(VariantType.VARIANT, "'{}'"));
    }
}
