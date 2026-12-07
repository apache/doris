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

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.nereids.exceptions.SparkDialectConverterErrorException;
import org.apache.doris.nereids.exceptions.SparkDialectInvalidSyntaxException;
import org.apache.doris.nereids.exceptions.SparkDialectUnsupportedException;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.sqlparser.spark.SparkParser;
import org.apache.doris.sqlparser.spark.SparkSqlParser;
import org.apache.doris.sqlparser.spark.SparkSyntaxException;

import java.util.List;
import java.util.function.Supplier;
import javax.annotation.Nullable;

/** Converts Spark SQL to Doris statements without native-parser fallback. */
public class SparkSqlDialectConverter {

    /** Parses Spark SQL into Doris statement representations. */
    public @Nullable List<StatementBase> parseSqlWithDialect(String sql, SessionVariable sessionVariable) {
        return convert(() -> {
            SparkParser.SingleStatementContext statement = SparkSqlParser.parse(sql);
            throw new UnsupportedSparkFeatureException(
                    "query plan conversion is not available in the routing infrastructure", statement.statement());
        });
    }

    private <Result> Result convert(Supplier<Result> builder) {
        try {
            return builder.get();
        } catch (SparkSyntaxException exception) {
            throw new SparkDialectInvalidSyntaxException(
                    exception.getMessage(), exception.getLine(), exception.getColumn());
        } catch (UnsupportedSparkFeatureException exception) {
            throw new SparkDialectUnsupportedException(
                    exception.getFeatureName(), exception.getLine(), exception.getColumn());
        } catch (Throwable throwable) {
            String message = throwable.getMessage() == null
                    ? throwable.getClass().getSimpleName() : throwable.getMessage();
            throw new SparkDialectConverterErrorException(message, throwable);
        }
    }
}
