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
import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.cdcclient.source.schema.CdcSourceColumn;

import java.io.Serializable;
import java.util.Locale;

import static org.apache.doris.cdcclient.utils.CdcTypeMapper.charToDorisType;
import static org.apache.doris.cdcclient.utils.CdcTypeMapper.require;
import static org.apache.doris.cdcclient.utils.CdcTypeMapper.unsupported;
import static org.apache.doris.cdcclient.utils.CdcTypeMapper.value;
import static org.apache.doris.cdcclient.utils.CdcTypeMapper.varcharToDorisType;

public final class MySqlTypeMapper implements CdcTypeMapper, Serializable {
    private static final long serialVersionUID = 1L;

    private final boolean oceanBase;
    private final boolean tinyInt1isBit;

    public MySqlTypeMapper(DataSource source, boolean tinyInt1isBit) {
        this.oceanBase = source == DataSource.OCEANBASE;
        this.tinyInt1isBit = tinyInt1isBit;
    }

    @Override
    public String mapType(CdcSourceColumn column) {
        require(
                !oceanBase || !"VECTOR".equalsIgnoreCase(column.getNativeType()),
                column,
                "supported OceanBase type");
        String mysqlTypeName = column.getNativeType().toUpperCase(Locale.ROOT);
        String[] typeFields = mysqlTypeName.split(" ");
        String mysqlType = typeFields[0];
        // ZEROFILL implies UNSIGNED in MySQL, including when it is omitted from the DDL.
        boolean unsigned =
                column.isUnsigned()
                        || mysqlTypeName.contains(" UNSIGNED")
                        || mysqlTypeName.contains(" ZEROFILL");
        int length = value(column.getLength());
        int scale = value(column.getScale());
        switch (mysqlType) {
            case "BOOLEAN":
            case "BOOL":
                return DorisType.BOOLEAN;
            case "TINYINT":
            case "INT1":
                if (unsigned) {
                    return DorisType.SMALLINT;
                }
                return tinyInt1isBit && length == 1 ? DorisType.BOOLEAN : DorisType.TINYINT;
            case "SMALLINT":
            case "INT2":
            case "YEAR":
                return unsigned ? DorisType.INT : DorisType.SMALLINT;
            case "MEDIUMINT":
            case "MIDDLEINT":
            case "INT3":
                return DorisType.INT;
            case "INT":
            case "INTEGER":
            case "INT4":
                return unsigned ? DorisType.BIGINT : DorisType.INT;
            case "BIGINT":
            case "INT8":
                return unsigned ? DorisType.LARGEINT : DorisType.BIGINT;
            case "FLOAT":
            case "FLOAT4":
                return DorisType.FLOAT;
            case "DOUBLE":
            case "FLOAT8":
            case "REAL":
                return DorisType.DOUBLE;
            case "DECIMAL":
            case "DEC":
            case "FIXED":
            case "NUMERIC":
                {
                    Integer precision = column.getPrecision();
                    require(precision != null && precision > 0, column, "decimal precision");
                    require(scale >= 0 && scale <= precision, column, "decimal scale");
                    long targetPrecision = (long) precision + (unsigned ? 1 : 0);
                    return targetPrecision > MAX_DECIMAL128_PRECISION
                            ? DorisType.STRING
                            : DorisType.DECIMAL + "(" + targetPrecision + "," + scale + ")";
                }
            case "DATE":
                return DorisType.DATE;
            case "DATETIME":
            case "TIMESTAMP":
                {
                    int timeScale = mysqlTimeScale(length, scale);
                    return String.format("%s(%d)", DorisType.DATETIME, timeScale);
                }
            case "CHAR":
            case "CHARACTER":
            case "NCHAR":
            case "NATIONAL":
                // DDL retains aliases that JDBC metadata reports as CHAR or VARCHAR.
                return mysqlTypeName.contains("VARYING") || mysqlTypeName.contains("VARCHAR")
                        ? varcharToDorisType(length)
                        : charToDorisType(length);
            case "VARCHAR":
            case "NVARCHAR":
                return varcharToDorisType(length);
            case "BIT":
                return length == 1 ? DorisType.BOOLEAN : DorisType.STRING;
            case "JSON":
                return DorisType.JSON;
            case "VECTOR":
                return String.format("%s<%s>", DorisType.ARRAY, DorisType.FLOAT);
            case "TINYBLOB":
            case "BLOB":
            case "MEDIUMBLOB":
            case "LONGBLOB":
            case "BINARY":
            case "VARBINARY":
            case "TIME":
            case "TINYTEXT":
            case "TEXT":
            case "MEDIUMTEXT":
            case "LONGTEXT":
            case "LONG":
            case "STRING":
            case "SET":
            case "ENUM":
                return DorisType.STRING;
            default:
                throw unsupported(column, "unrecognized MySQL type");
        }
    }

    private static int mysqlTimeScale(int length, int scale) {
        if (scale >= 0 && scale <= 6) {
            return scale;
        }
        if (length >= 0 && length <= 6) {
            return length;
        }
        return 0;
    }
}
