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

package org.apache.doris.plugin.dialect;

import org.apache.doris.analysis.StatementBase;
import org.apache.doris.common.util.DigitalVersion;
import org.apache.doris.metric.MetricRepo;
import org.apache.doris.nereids.exceptions.DialectConversionException;
import org.apache.doris.nereids.exceptions.DialectConverterErrorException;
import org.apache.doris.nereids.exceptions.DialectInvalidSyntaxException;
import org.apache.doris.nereids.exceptions.DialectUnsupportedException;
import org.apache.doris.nereids.parser.Dialect;
import org.apache.doris.nereids.parser.SqlDialectConverter;
import org.apache.doris.nereids.parser.SqlDialectConverterRegistry;
import org.apache.doris.plugin.DialectConverterPlugin;
import org.apache.doris.plugin.Plugin;
import org.apache.doris.plugin.PluginInfo;
import org.apache.doris.plugin.PluginInfo.PluginType;
import org.apache.doris.plugin.PluginMgr;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableSet;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.List;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Built-in dialect plugin backed by {@link SqlDialectConverterRegistry}.
 *
 * <p>Runs at lower priority than user-installed dialect plugins and the built-in HTTP conversion
 * plugin, so external plugins and configured HTTP conversion services always take precedence.
 */
public class EmbeddedDialectConverterPlugin extends Plugin implements DialectConverterPlugin {
    private static final Logger LOG = LogManager.getLogger(EmbeddedDialectConverterPlugin.class);
    private static final int BUILTIN_EMBEDDED_PRIORITY = -200;

    private final PluginInfo pluginInfo;

    public EmbeddedDialectConverterPlugin() {
        this.pluginInfo = new PluginInfo(
                PluginMgr.BUILTIN_PLUGIN_PREFIX + "EmbeddedSqlDialectConverter",
                PluginType.DIALECT,
                "builtin embedded sql dialect converter",
                DigitalVersion.fromString("2.1.0"),
                DigitalVersion.fromString("1.8.31"),
                EmbeddedDialectConverterPlugin.class.getName(),
                null,
                null);
    }

    public PluginInfo getPluginInfo() {
        return pluginInfo;
    }

    @Override
    public ImmutableSet<Dialect> acceptDialects() {
        return SqlDialectConverterRegistry.supportedDialects();
    }

    @Override
    public int priority() {
        return BUILTIN_EMBEDDED_PRIORITY;
    }

    @Override
    public @Nullable List<StatementBase> parseSqlWithDialect(String sql, SessionVariable sessionVariable) {
        @Nullable Dialect dialect = Dialect.getByName(sessionVariable.getSqlDialect());
        if (dialect == null) {
            return null;
        }
        Optional<SqlDialectConverter> converterOpt = SqlDialectConverterRegistry.get(dialect);
        if (!converterOpt.isPresent()) {
            return null;
        }
        return convertWithMetrics(dialect, sql, sessionVariable, converterOpt.get());
    }

    private @Nullable List<StatementBase> convertWithMetrics(
            Dialect dialect, String sql, SessionVariable sessionVariable, SqlDialectConverter converter) {
        String dialectLabel = dialect.getDialectName();
        try {
            Optional<List<StatementBase>> converted = converter.convert(sql, sessionVariable);
            if (converted != null) {
                if (!converted.isPresent()) {
                    if (MetricRepo.isInit) {
                        MetricRepo.COUNTER_DIALECT_NATIVE_ROUTE.getOrAdd(dialectLabel).increase(1L);
                    }
                    return null;
                }
                List<StatementBase> statementBases = converted.get();
                if (CollectionUtils.isNotEmpty(statementBases)) {
                    if (MetricRepo.isInit) {
                        MetricRepo.COUNTER_DIALECT_CONVERT_SUCCESS.getOrAdd(dialectLabel).increase(1L);
                    }
                    return statementBases;
                }
            }
        } catch (DialectConversionException exception) {
            if (exception instanceof DialectInvalidSyntaxException) {
                if (MetricRepo.isInit) {
                    MetricRepo.COUNTER_DIALECT_INVALID_SYNTAX.getOrAdd(dialectLabel).increase(1L);
                }
            } else if (exception instanceof DialectUnsupportedException) {
                if (MetricRepo.isInit) {
                    MetricRepo.COUNTER_DIALECT_UNSUPPORTED.getOrAdd(dialectLabel).increase(1L);
                }
            } else {
                increaseConverterError(dialectLabel);
            }
            throw exception;
        } catch (Exception exception) {
            increaseConverterError(dialectLabel);
            LOG.warn("Dialect {} converter failed with an unexpected error: {}.",
                    dialectLabel, exception.getClass().getName(), exception);
            throw new DialectConverterErrorException(
                    dialect, dialectLabel + " dialect converter failed", exception);
        }

        increaseConverterError(dialectLabel);
        throw new DialectConverterErrorException(
                dialect, dialectLabel + " dialect converter produced no result");
    }

    private static void increaseConverterError(String dialectLabel) {
        if (MetricRepo.isInit) {
            MetricRepo.COUNTER_DIALECT_CONVERTER_ERROR.getOrAdd(dialectLabel).increase(1L);
        }
    }
}
