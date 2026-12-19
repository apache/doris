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

package org.apache.doris.cdcclient.utils;

import org.apache.doris.cdcclient.common.DorisType;
import org.apache.doris.cdcclient.source.schema.CdcSourceColumn;

import java.util.Locale;
import java.util.Set;

import static org.apache.doris.cdcclient.utils.CdcTypeMapper.charToDorisType;
import static org.apache.doris.cdcclient.utils.CdcTypeMapper.require;
import static org.apache.doris.cdcclient.utils.CdcTypeMapper.value;

public final class PostgresTypeMapper implements CdcTypeMapper {
    // The reader cannot decode arrays of every supported scalar type.
    private static final Set<String> SUPPORTED_ARRAY_TYPES =
            Set.of(
                    "int2",
                    "int4",
                    "int8",
                    "float4",
                    "float8",
                    "numeric",
                    "bool",
                    "bpchar",
                    "varchar",
                    "text",
                    "date",
                    "timestamp",
                    "timestamptz",
                    "json",
                    "jsonb",
                    "uuid");

    @Override
    public String mapType(CdcSourceColumn column) {
        boolean array = column.getArrayDimensions() != null;
        String nativeType = column.getNativeType();
        if (array) {
            require(column.getArrayDimensions() == 1, column, "one-dimensional array element");
            nativeType = nativeType.substring(1).toLowerCase(Locale.ROOT);
            if (!SUPPORTED_ARRAY_TYPES.contains(nativeType)) {
                throw CdcTypeMapper.unsupported(
                        column, "Unsupported PostgreSQL array element type");
            }
        }
        Integer precision =
                "numeric".equalsIgnoreCase(nativeType) ? column.getPrecision() : column.getLength();
        String type = pgType(nativeType, value(precision), value(column.getScale()));
        if (array) {
            // Keep bpchar elements as strings; table arrays cannot contain JSON.
            String elementType =
                    "bpchar".equalsIgnoreCase(nativeType) || DorisType.JSON.equals(type)
                            ? DorisType.STRING
                            : type;
            return DorisType.ARRAY + "<" + elementType + ">";
        }
        return type;
    }

    /** Map a PostgreSQL native type name to a Doris type string. */
    private static String pgType(String pgTypeName, int length, int scale) {
        switch (pgTypeName.toLowerCase(Locale.ROOT)) {
            case "bool":
                return DorisType.BOOLEAN;
            case "bit":
                return length == 1 ? DorisType.BOOLEAN : DorisType.STRING;
            case "int2":
            case "smallserial":
                return DorisType.SMALLINT;
            case "int4":
            case "serial":
                return DorisType.INT;
            case "int8":
            case "bigserial":
                return DorisType.BIGINT;
            case "float4":
                return DorisType.FLOAT;
            case "float8":
                return DorisType.DOUBLE;
            case "numeric":
                {
                    if (length <= 0
                            || length > MAX_DECIMAL128_PRECISION
                            || scale < 0
                            || scale > length) {
                        return DorisType.STRING;
                    }
                    return DorisType.DECIMAL + "(" + length + "," + scale + ")";
                }
            case "bpchar":
                return charToDorisType(length);
            case "date":
                return DorisType.DATE;
            case "timestamp":
            case "timestamptz":
                {
                    int timeScale = scale >= 0 && scale <= 6 ? scale : 6;
                    return DorisType.DATETIME + "(" + timeScale + ")";
                }
                // All remaining types map to STRING (aligned with JdbcPostgreSQLClient)
            case "point":
            case "line":
            case "lseg":
            case "box":
            case "path":
            case "polygon":
            case "circle":
            case "varchar":
            case "text":
            case "time":
            case "timetz":
            case "interval":
            case "cidr":
            case "inet":
            case "macaddr":
            case "macaddr8":
            case "varbit":
            case "uuid":
            case "bytea":
            case "xml":
            case "hstore":
                return DorisType.STRING;
            case "json":
            case "jsonb":
                return DorisType.JSON;
            default:
                throw new UnsupportedTypeException("Unrecognized PostgreSQL type: " + pgTypeName);
        }
    }
}
