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

package org.apache.doris.qe.protocol;

import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.qe.AutoCloseConnectContext;
import org.apache.doris.qe.ConnectContext;

import org.junit.jupiter.api.Assertions;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Reads a protocol sample: a table in the directory of the golden files that a unit test of the
 * backend reads as well ({@code be/test/testutil/protocol_sample.h}). The frontend and the backend
 * each check their own part of a protocol against the same lines, so that neither side can change
 * what the other one relies on without a test of that side failing.
 */
public final class ProtocolSample {
    private static final String NULLABLE = " NULL";

    private ProtocolSample() {
    }

    /** The cells of each line, which " | " separates. Skips blank lines and comments, which start with '#'. */
    public static List<List<String>> readTable(String sampleName) throws IOException {
        List<List<String>> rows = new ArrayList<>();
        for (String line : Files.readAllLines(ProtocolGolden.resolve(sampleName), StandardCharsets.UTF_8)) {
            if (!line.isEmpty() && !line.startsWith("#")) {
                rows.add(Arrays.asList(line.trim().split(" +\\| +")));
            }
        }
        Assertions.assertFalse(rows.isEmpty(), sampleName + " has no lines");
        return rows;
    }

    /**
     * Whether a column that SQL declares as {@code sqlType} can hold NULL. An AGG_STATE can only if
     * NULL follows the type: queries make such columns, but tables have none.
     */
    public static boolean isNullable(String sqlType) {
        return !typeOf(sqlType).isAggStateType() || sqlType.endsWith(NULLABLE);
    }

    /** The type of a column that SQL declares as {@code sqlType}, or of the literal NULL. */
    public static Type typeOf(String sqlType) {
        if (sqlType.equals("NULL")) {
            return Type.NULL;
        }
        if (sqlType.endsWith(NULLABLE)) {
            return typeOf(sqlType.substring(0, sqlType.length() - NULLABLE.length()));
        }
        try (AutoCloseConnectContext session = new AutoCloseConnectContext(new ConnectContext())) {
            // Decimals of more than 38 digits are off by default.
            session.connectContext.getSessionVariable().enableDecimal256 = true;
            return DataType.convertFromString(sqlType).toCatalogDataType();
        }
    }
}
