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

package org.apache.doris.nereids.parser;

import org.apache.doris.nereids.parser.spark.SparkSqlDialectConverter;

import com.google.common.collect.ImmutableSet;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import javax.annotation.Nullable;

/**
 * Registry of embedded {@link SqlDialectConverter} implementations keyed by {@link Dialect}.
 */
public final class SqlDialectConverterRegistry {
    private static final Map<Dialect, SqlDialectConverter> CONVERTERS = new ConcurrentHashMap<>();

    static {
        registerDefaults();
    }

    private SqlDialectConverterRegistry() {
    }

    private static void registerDefaults() {
        register(new SparkSqlDialectConverter());
    }

    private static void register(SqlDialectConverter converter) {
        Objects.requireNonNull(converter, "converter");
        CONVERTERS.put(Objects.requireNonNull(converter.getDialect(), "dialect"), converter);
    }

    /** Returns the embedded converter registered for {@code dialect}, if any. */
    public static Optional<SqlDialectConverter> get(@Nullable Dialect dialect) {
        if (dialect == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(CONVERTERS.get(dialect));
    }

    /** Returns all dialects that currently have a registered embedded converter. */
    public static ImmutableSet<Dialect> supportedDialects() {
        return ImmutableSet.copyOf(CONVERTERS.keySet());
    }

    static void registerForTest(Dialect dialect, SqlDialectConverter converter) {
        CONVERTERS.put(Objects.requireNonNull(dialect, "dialect"), Objects.requireNonNull(converter, "converter"));
    }

    static void resetForTest() {
        CONVERTERS.clear();
        registerDefaults();
    }
}
