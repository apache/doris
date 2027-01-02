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

public interface CdcTypeMapper {
    int MAX_DECIMAL128_PRECISION = 38;
    int MAX_CHAR_LENGTH = 255;
    int MAX_VARCHAR_LENGTH = 65533;

    CdcTypeMapper MYSQL = new MySqlTypeMapper(DataSource.MYSQL, false);
    CdcTypeMapper OCEANBASE = new MySqlTypeMapper(DataSource.OCEANBASE, false);
    CdcTypeMapper POSTGRES = new PostgresTypeMapper();

    static CdcTypeMapper forSource(DataSource source) {
        switch (source) {
            case MYSQL:
                return MYSQL;
            case OCEANBASE:
                return OCEANBASE;
            case POSTGRES:
                return POSTGRES;
            default:
                throw new UnsupportedTypeException("Unsupported source " + source);
        }
    }

    default String map(CdcSourceColumn column, boolean primaryKey) {
        require(column.getNativeType() != null, column, "native type");
        String type = mapType(column);
        return primaryKey && (type.equals(DorisType.STRING) || type.equals(DorisType.JSON))
                ? DorisType.VARCHAR + "(" + MAX_VARCHAR_LENGTH + ")"
                : type;
    }

    String mapType(CdcSourceColumn column);

    final class UnsupportedTypeException extends IllegalArgumentException {
        public UnsupportedTypeException(String message) {
            super(message);
        }
    }

    static int value(Integer value) {
        return value == null ? -1 : value;
    }

    static UnsupportedTypeException unsupported(CdcSourceColumn column, String reason) {
        return new UnsupportedTypeException(
                column.getName() + " (" + column.getNativeType() + "): " + reason);
    }

    static void require(boolean condition, CdcSourceColumn column, String field) {
        if (!condition) {
            throw unsupported(column, "Missing or invalid " + field);
        }
    }

    static String charToDorisType(int length) {
        if (length <= 0) {
            return DorisType.STRING;
        }
        long len = (long) length * 3;
        if (len > MAX_VARCHAR_LENGTH) {
            return DorisType.STRING;
        }
        if (len > MAX_CHAR_LENGTH) {
            return String.format("%s(%d)", DorisType.VARCHAR, len);
        }
        return String.format("%s(%d)", DorisType.CHAR, len);
    }

    static String varcharToDorisType(int length) {
        if (length <= 0) {
            return DorisType.STRING;
        }
        long len = (long) length * 3;
        if (len > MAX_VARCHAR_LENGTH) {
            return DorisType.STRING;
        }
        return String.format("%s(%d)", DorisType.VARCHAR, len);
    }
}
