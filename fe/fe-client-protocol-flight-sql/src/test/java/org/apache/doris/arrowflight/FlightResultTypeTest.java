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

package org.apache.doris.arrowflight;

import org.apache.doris.arrowflight.FlightSqlQuerySchema.UndiscoverableSchemaException;
import org.apache.doris.catalog.Type;
import org.apache.doris.qe.protocol.ProtocolSample;
import org.apache.doris.thrift.TPrimitiveType;

import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.EnumSet;
import java.util.Locale;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Compares the fields that GetSchema and Prepare announce for the columns of a query with a sample
 * of what the backend sends for them. The backend checks its side against the same file:
 * {@code be/test/format/arrow/arrow_flight_result_type_test.cpp}.
 */
public class FlightResultTypeTest {
    private static final String SAMPLE = "flight-result-types.txt";

    /** These never are the type of a result column. */
    private static final Set<TPrimitiveType> NO_RESULT_TYPES = EnumSet.of(TPrimitiveType.INVALID_TYPE,
            TPrimitiveType.UNSUPPORTED, TPrimitiveType.ALL, TPrimitiveType.LAMBDA_FUNCTION, TPrimitiveType.BINARY,
            TPrimitiveType.DECIMAL_DEPRACTED, TPrimitiveType.UINT32, TPrimitiveType.UINT64,
            TPrimitiveType.FIXED_LENGTH_OBJECT);

    private static Stream<Arguments> sample() throws IOException {
        return ProtocolSample.readTable(SAMPLE).stream()
                .map(row -> Arguments.of(row.get(0), row.get(row.size() - 1)));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("sample")
    public void announcesWhatTheBackendSends(String sqlType, String expected) {
        Type type = ProtocolSample.typeOf(sqlType);
        boolean nullable = ProtocolSample.isNullable(sqlType);
        String announced;
        try {
            announced = describe(FlightSqlQuerySchema.field("c", type, nullable, "Asia/Shanghai"));
        } catch (UndiscoverableSchemaException | UnsupportedOperationException e) {
            announced = "nothing";
        }
        Assertions.assertEquals(expected, announced);
    }

    @Test
    public void everyResultTypeIsInTheSample() throws IOException {
        Set<TPrimitiveType> missing = EnumSet.complementOf(EnumSet.copyOf(NO_RESULT_TYPES));
        for (String sqlType : sample().map(row -> (String) row.get()[0]).collect(Collectors.toList())) {
            missing.remove(ProtocolSample.typeOf(sqlType).getPrimitiveType().toThrift());
        }
        Assertions.assertTrue(missing.isEmpty(), "add " + missing + " to " + SAMPLE
                + ", with the field that the backend sends for them");
    }

    /** Writes a field as the sample does. */
    private static String describe(Field field) {
        String extension = field.getMetadata().get(ArrowType.ExtensionType.EXTENSION_METADATA_KEY_NAME);
        ArrowType storage = field.getType() instanceof ArrowType.ExtensionType
                ? ((ArrowType.ExtensionType) field.getType()).storageType() : field.getType();
        String type = nameOf(storage);
        if (!field.getChildren().isEmpty()) {
            type += field.getChildren().stream().map(child -> child.getName() + ": " + describe(child))
                    .collect(Collectors.joining(", ", "<", ">"));
        }
        if (extension != null) {
            type = extension + "(" + type + ")";
        }
        String marker = field.getMetadata().get("doris_type");
        return type + (field.isNullable() ? "" : " not null") + (marker == null ? "" : " [" + marker + "]");
    }

    /** The name that Arrow C++ prints for a type, without its children. */
    private static String nameOf(ArrowType type) {
        switch (type.getTypeID()) {
            case Int:
                ArrowType.Int integer = (ArrowType.Int) type;
                return (integer.getIsSigned() ? "int" : "uint") + integer.getBitWidth();
            case FloatingPoint:
                FloatingPointPrecision precision = ((ArrowType.FloatingPoint) type).getPrecision();
                return precision == FloatingPointPrecision.HALF ? "halffloat"
                        : precision == FloatingPointPrecision.SINGLE ? "float" : "double";
            case Utf8:
                return "string";
            case FixedSizeBinary:
                return "fixed_size_binary[" + ((ArrowType.FixedSizeBinary) type).getByteWidth() + "]";
            case Decimal:
                ArrowType.Decimal decimal = (ArrowType.Decimal) type;
                return "decimal" + decimal.getBitWidth() + "(" + decimal.getPrecision() + ", " + decimal.getScale()
                        + ")";
            case Date:
                return ((ArrowType.Date) type).getUnit() == DateUnit.DAY ? "date32[day]" : "date64[ms]";
            case Timestamp:
                ArrowType.Timestamp timestamp = (ArrowType.Timestamp) type;
                return "timestamp[" + nameOf(timestamp.getUnit())
                        + (timestamp.getTimezone() == null ? "" : ", tz=" + timestamp.getTimezone()) + "]";
            default:
                // Bool, Binary, List, Map, and Struct.
                return type.getTypeID().name().toLowerCase(Locale.ROOT);
        }
    }

    private static String nameOf(TimeUnit unit) {
        switch (unit) {
            case SECOND:
                return "s";
            case MILLISECOND:
                return "ms";
            case MICROSECOND:
                return "us";
            default:
                return "ns";
        }
    }
}
