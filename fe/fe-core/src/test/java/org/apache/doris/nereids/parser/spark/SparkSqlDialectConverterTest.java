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

package org.apache.doris.nereids.parser.spark;

import org.apache.doris.nereids.exceptions.SparkDialectInvalidSyntaxException;
import org.apache.doris.nereids.exceptions.SparkDialectUnsupportedException;
import org.apache.doris.qe.SessionVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Optional;

/** Tests the conversion boundary before query plan builders are introduced. */
public class SparkSqlDialectConverterTest {
    private final SparkSqlDialectConverter converter = new SparkSqlDialectConverter();
    private final SessionVariable sessionVariable = new SessionVariable();

    @Test
    public void testBridgesParserSyntaxErrorAtConversionBoundary() {
        SparkDialectInvalidSyntaxException error = Assertions.assertThrowsExactly(
                SparkDialectInvalidSyntaxException.class,
                () -> converter.parseSqlWithDialect("SELECT FROM", sessionVariable));

        Assertions.assertEquals(Optional.of(1), error.getLine());
        Assertions.assertEquals(Optional.of(7), error.getColumn());
    }

    @Test
    public void testBridgesUnclosedCommentLocation() {
        SparkDialectInvalidSyntaxException error = Assertions.assertThrowsExactly(
                SparkDialectInvalidSyntaxException.class,
                () -> converter.parseSqlWithDialect("SELECT 1\nFROM t\n/* unclosed", sessionVariable));

        Assertions.assertEquals(Optional.of(3), error.getLine());
        Assertions.assertEquals(Optional.of(0), error.getColumn());
    }

    @Test
    public void testValidQueryIsExplicitlyUnsupportedUntilBuildersAreAdded() {
        SparkDialectUnsupportedException error = Assertions.assertThrowsExactly(
                SparkDialectUnsupportedException.class,
                () -> converter.parseSqlWithDialect("SELECT 1", sessionVariable));

        Assertions.assertEquals("query plan conversion is not available in the routing infrastructure",
                error.getFeatureName());
        Assertions.assertEquals(Optional.of(1), error.getLine());
        Assertions.assertEquals(Optional.of(0), error.getColumn());
    }
}
