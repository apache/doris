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
import org.apache.doris.nereids.exceptions.DialectInvalidSyntaxException;
import org.apache.doris.nereids.exceptions.DialectUnsupportedException;
import org.apache.doris.nereids.parser.Dialect;
import org.apache.doris.nereids.parser.SqlDialectConverter;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.sqlparser.spark.SparkDispatchClassifier;
import org.apache.doris.sqlparser.spark.SparkParser;
import org.apache.doris.sqlparser.spark.SparkSyntaxException;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/** Converts Spark SQL queries to Doris statements without native-parser fallback. */
public class SparkSqlDialectConverter implements SqlDialectConverter {

    @Override
    public Dialect getDialect() {
        return Dialect.SPARK;
    }

    @Override
    public Optional<List<StatementBase>> convert(String sql, SessionVariable sessionVariable) {
        SparkDispatchClassifier.Classification classification = SparkDispatchClassifier.classifyAndParse(sql);
        if (classification.getDispatch() == SparkDispatchClassifier.SparkDispatch.NATIVE) {
            return Optional.empty();
        }
        if (classification.getSyntaxError().isPresent()) {
            SparkSyntaxException exception = classification.getSyntaxError().get();
            throw new DialectInvalidSyntaxException(
                    Dialect.SPARK, exception.getMessage(), exception.getLine(), exception.getColumn());
        }
        SparkParser.SingleStatementContext statement = classification.getStatement()
                .orElseThrow(() -> new IllegalStateException("Spark classification produced neither AST nor error"));
        return Optional.of(convertQuery(() -> {
            throw new UnsupportedSparkFeatureException(
                    "query plan conversion is not available in the routing infrastructure", statement.statement());
        }));
    }

    private <Result> Result convertQuery(Supplier<Result> builder) {
        try {
            return builder.get();
        } catch (UnsupportedSparkFeatureException exception) {
            throw new DialectUnsupportedException(
                    Dialect.SPARK, exception.getFeatureName(), exception.getLine(), exception.getColumn());
        }
    }
}
