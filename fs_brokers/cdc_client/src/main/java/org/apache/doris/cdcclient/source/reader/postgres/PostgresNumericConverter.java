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

import org.apache.doris.cdcclient.utils.PostgresNumericUtils;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.errors.ConnectException;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

import io.debezium.connector.postgresql.PgOid;
import io.debezium.connector.postgresql.PostgresValueConverter;
import io.debezium.data.SpecialValueDecimal;
import io.debezium.data.VariableScaleDecimal;
import io.debezium.jdbc.JdbcValueConverters.DecimalMode;
import io.debezium.spi.converter.CustomConverter;
import io.debezium.spi.converter.RelationalColumn;

/** Preserves finite PostgreSQL numerics and maps special values to NULL. */
public class PostgresNumericConverter implements CustomConverter<SchemaBuilder, RelationalColumn> {
    // Unconstrained numeric metadata may report the JDBC display length instead of precision.
    private static final int VARIABLE_SCALE_DECIMAL_LENGTH = 131089;

    @Override
    public void configure(Properties properties) {}

    /**
     * Schema selection adapted from PostgresValueConverter.numericSchema/isVariableScaleDecimal in
     * Debezium 1.9.8.Final, with normalized scale and nullable special values.
     */
    @Override
    public void converterFor(
            RelationalColumn field, ConverterRegistration<SchemaBuilder> registration) {
        boolean array = field.nativeType() == PgOid.NUMERIC_ARRAY;
        if (!array && field.nativeType() != PgOid.NUMERIC) {
            return;
        }
        int scale = PostgresNumericUtils.normalizeScale(field.scale().orElse(0));
        int precision = field.length().orElse(-1);
        boolean variable =
                (precision == 0 || precision == VARIABLE_SCALE_DECIMAL_LENGTH) && scale == 0;
        SchemaBuilder decimal =
                variable
                        ? VariableScaleDecimal.builder()
                        : SpecialValueDecimal.builder(DecimalMode.PRECISE, precision, scale);
        // Special values can produce NULL even for a NOT NULL source column.
        Schema elementSchema = decimal.optional().build();
        SchemaBuilder schema = array ? SchemaBuilder.array(elementSchema) : decimal;
        registration.register(
                schema,
                value -> {
                    if (value == null) {
                        return null;
                    }
                    return array
                            ? numericArray((Array) value, elementSchema, variable, scale)
                            : decimal(value, elementSchema, variable, scale);
                });
    }

    /**
     * Adapted from PostgresValueConverter.convertDecimal and
     * JdbcValueConverters.withScaleAdjustedIfNeeded in Debezium 1.9.8.Final. Maps special values to
     * NULL and also aligns negative scales.
     */
    private static Object decimal(Object value, Schema schema, boolean variable, int scale) {
        if (value instanceof SpecialValueDecimal) {
            value = ((SpecialValueDecimal) value).getDecimalValue().orElse(null);
        }
        if (value == null) {
            return null;
        }
        BigDecimal decimal = (BigDecimal) value;
        if (variable) {
            decimal = decimal.stripTrailingZeros();
            if (decimal.scale() < 0) {
                decimal = decimal.setScale(0);
            }
            return VariableScaleDecimal.fromLogical(schema, decimal);
        }
        return scale < 0 || scale > decimal.scale() ? decimal.setScale(scale) : decimal;
    }

    private static List<Object> numericArray(
            Array array, Schema schema, boolean variable, int scale) {
        List<Object> converted = new ArrayList<>();
        try (ResultSet elements = array.getResultSet()) {
            if (elements.getMetaData().getColumnType(2) == Types.ARRAY) {
                throw new IllegalArgumentException(
                        "Multidimensional numeric arrays are not supported");
            }
            while (elements.next()) {
                // getObject/getBigDecimal cannot preserve numeric infinities in the current driver.
                String text = elements.getString(2);
                BigDecimal value =
                        text == null || PostgresValueConverter.toSpecialValue(text).isPresent()
                                ? null
                                : new BigDecimal(text);
                converted.add(decimal(value, schema, variable, scale));
            }
        } catch (SQLException e) {
            throw new ConnectException("Failed to read PostgreSQL numeric array", e);
        }
        return converted;
    }
}
