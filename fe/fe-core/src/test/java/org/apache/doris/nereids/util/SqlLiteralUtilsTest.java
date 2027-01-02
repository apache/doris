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

package org.apache.doris.nereids.util;

import org.apache.doris.qe.SqlModeHelper;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class SqlLiteralUtilsTest {
    @Test
    void reusesTextWhenThereIsNothingToUnescape() {
        String plain = "plain text 中文";
        Assertions.assertSame(plain, SqlLiteralUtils.unescapeBackSlash(plain));
    }

    @Test
    void decodesEscapesBetweenLongRunsAndPreservesATrailingBackslash() {
        String run = "abc中文😀".repeat(1024);
        Assertions.assertEquals(run + "\n" + run + "\t\\", SqlLiteralUtils.unescapeBackSlash(
                run + "\\n" + run + "\\t\\"));
        Assertions.assertEquals("\n\t\r\b\0\032\\_\\%\\x",
                SqlLiteralUtils.unescapeBackSlash("\\n\\t\\r\\b\\0\\Z\\_\\%\\\\\\x"));
    }

    @Test
    void collapsesDoubledQuotesBeforeDecodingBackslashes() {
        String run = "abc".repeat(4096);
        for (String quote : new String[] {"'", "\""}) {
            String sql = quote + run + quote + quote + "\\n" + run + quote;
            Assertions.assertEquals(run + quote + "\n" + run,
                    SqlModeHelper.withSqlMode(0L, () -> SqlLiteralUtils.parseStringLiteral(sql)));
            Assertions.assertEquals(run + quote + "\\n" + run,
                    SqlModeHelper.withSqlMode(SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES,
                            () -> SqlLiteralUtils.parseStringLiteral(sql)));
        }
    }
}
