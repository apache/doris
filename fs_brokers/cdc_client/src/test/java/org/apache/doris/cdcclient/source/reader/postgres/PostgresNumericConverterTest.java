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

package org.apache.doris.cdcclient.source.reader.postgres;

import io.debezium.connector.postgresql.PgOid;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class PostgresNumericConverterTest {
    @Test
    void scalarNumericRetainsPrecisionAndNullableContract() {
        var schema = new AtomicReference<SchemaBuilder>();
        var converter = converter(PgOid.NUMERIC, 20, 6, schema);
        assertTrue(schema.get().isOptional());
        for (var special : Arrays.asList(SpecialValueDecimal.NOT_A_NUMBER,
                SpecialValueDecimal.POSITIVE_INF, SpecialValueDecimal.NEGATIVE_INF)) {
            assertNull(converter.convert(special));
        }
        assertEquals(new BigDecimal("12345678901234.123456"), converter.convert(
                new SpecialValueDecimal(new BigDecimal("12345678901234.123456"))));
        for (int scale : new int[] {-2, 2046}) {
            var negative = converter(PgOid.NUMERIC, 4, scale, schema);
            BigDecimal value = (BigDecimal) negative.convert(new SpecialValueDecimal(new BigDecimal("12400")));
            assertEquals(new BigDecimal("1.24E+4"), value);
            assertNotNull(org.apache.kafka.connect.data.Decimal.fromLogical(schema.get().build(), value));
        }
        for (int precision : new int[] {0, 131089}) {
            var unbounded = converter(PgOid.NUMERIC, precision, 0, schema);
            var logical = (Struct) unbounded.convert(new SpecialValueDecimal(new BigDecimal("123456789.00001")));
            assertEquals(new BigDecimal("123456789.00001"),
                    VariableScaleDecimal.toLogical(logical).getDecimalValue().get());
        }
    }

    @Test
    void numericArrayConversionRetainsFiniteElementsAndNullPositions() throws Exception {
        var schema = new AtomicReference<SchemaBuilder>();
        var converter = converter(PgOid.NUMERIC_ARRAY, 20, 6, schema);
        var array = array(Types.NUMERIC, "12345678901234.123456", "NaN", "Infinity", "-Infinity", null, "-9");
        assertEquals(Arrays.asList(new BigDecimal("12345678901234.123456"), null, null, null, null,
                new BigDecimal("-9.000000")), converter.convert(array));
        assertTrue(schema.get().valueSchema().isOptional());
        Mockito.verify(array.getResultSet()).close();
        Mockito.verify(array.getResultSet(), Mockito.never()).getObject(2);
        Mockito.verify(array, Mockito.never()).getArray();
    }

    @Test
    void numericArraysDistinguishEmptyArrayAndNulls() throws Exception {
        var converter = converter(PgOid.NUMERIC_ARRAY, 0, 0, new AtomicReference<>());
        var empty = array(Types.NUMERIC);
        assertEquals(List.of(), converter.convert(empty));
        Mockito.verify(empty.getResultSet()).close();
        assertNull(converter.convert(null));
        assertEquals(Arrays.asList((Object) null), converter.convert(array(Types.NUMERIC, (String) null)));
    }

    @Test
    void numericArraysRejectMultidimensionalAndMalformedValuesAndCloseResults() throws Exception {
        var converter = converter(PgOid.NUMERIC_ARRAY, 20, 6, new AtomicReference<>());
        var multidimensional = array(Types.ARRAY, "{1,2}");
        assertThrows(IllegalArgumentException.class, () -> converter.convert(multidimensional));
        Mockito.verify(multidimensional.getResultSet()).close();
        var malformed = array(Types.NUMERIC, "wrong");
        assertThrows(NumberFormatException.class, () -> converter.convert(malformed));
        Mockito.verify(malformed.getResultSet()).close();
    }

    @Test
    void numericArrayReadFailuresRetainCauseAndCloseResults() throws Exception {
        var converter = converter(PgOid.NUMERIC_ARRAY, 20, 6, new AtomicReference<>());
        var array = array(Types.NUMERIC, "1");
        var rows = array.getResultSet();
        var cause = new SQLException("read failed");
        Mockito.doThrow(cause).when(rows).getString(2);
        var failure = assertThrows(ConnectException.class, () -> converter.convert(array));
        assertSame(cause, failure.getCause());
        Mockito.verify(rows).close();
    }

    private Array array(int elementType, String... values) throws SQLException {
        var metadata = Mockito.mock(ResultSetMetaData.class);
        Mockito.when(metadata.getColumnType(2)).thenReturn(elementType);
        var rows = Mockito.mock(ResultSet.class);
        Mockito.when(rows.getMetaData()).thenReturn(metadata);
        var index = new AtomicInteger(-1);
        Mockito.when(rows.next()).thenAnswer(invocation -> index.incrementAndGet() < values.length);
        Mockito.when(rows.getString(2)).thenAnswer(invocation -> values[index.get()]);
        var array = Mockito.mock(Array.class);
        Mockito.when(array.getResultSet()).thenReturn(rows);
        return array;
    }

    private CustomConverter.Converter converter(
            int nativeType, int precision, int scale, AtomicReference<SchemaBuilder> schema) {
        RelationalColumn column = Mockito.mock(RelationalColumn.class);
        Mockito.when(column.nativeType()).thenReturn(nativeType);
        Mockito.when(column.length()).thenReturn(OptionalInt.of(precision));
        Mockito.when(column.scale()).thenReturn(OptionalInt.of(scale));
        var converter = new AtomicReference<CustomConverter.Converter>();
        new PostgresNumericConverter().converterFor(column, (builder, conversion) -> {
            schema.set(builder);
            converter.set(conversion);
        });
        return converter.get();
    }
}
