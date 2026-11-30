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

package org.apache.doris.connector.paimon;

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.mvcc.ConnectorTimeTravelSpec;
import org.apache.doris.connector.spi.search.ConnectorSearchFilter;
import org.apache.doris.connector.spi.search.ConnectorSearchFunction;
import org.apache.doris.connector.spi.search.ConnectorSearchRequest;
import org.apache.doris.thrift.TExternalSearchQuery;
import org.apache.doris.thrift.TExternalSearchRequest;
import org.apache.doris.thrift.TSearchVector;
import org.apache.doris.thrift.TVectorElementType;
import org.apache.doris.thrift.TVectorMetric;
import org.apache.doris.thrift.TVectorSearchOptions;
import org.apache.doris.thrift.TVectorSearchParams;

import com.google.common.collect.ImmutableSet;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonParser;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Paimon's vector-search arguments; the engine only owns the table argument and Doris filter binding. */
final class PaimonSearchArguments {
    private static final int MAX_CANDIDATES = 100_000;
    private static final String NAME = "vector_search";
    private static final Set<String> PROPERTIES = ImmutableSet.of(
            "column", "query_vector", "top_k", "offset", "metric", "filter", "prefilter",
            "nprobes", "refine_factor", "use_index", "version", "timestamp", "tag", "branch");
    final long topK;
    final long offset;
    final Optional<String> filter;
    final boolean prefilter;
    final TExternalSearchRequest request;
    final Optional<ConnectorTimeTravelSpec> timeTravel;

    PaimonSearchArguments(ConnectorSearchRequest search) {
        if (search.getFunction() != ConnectorSearchFunction.VECTOR_SEARCH) {
            throw new DorisConnectorException("Paimon supports only vector_search");
        }
        if (!search.getDeferredArguments().isEmpty()) {
            throw new DorisConnectorException("Paimon vector_search parameters must be constant");
        }
        // The shared TVF already normalized names; the connector owns their vocabulary and values.
        Map<String, String> params = search.getArguments();
        for (String key : params.keySet()) {
            if (!PROPERTIES.contains(key)) {
                throw new DorisConnectorException("'" + key + "' is an invalid property for vector_search()");
            }
        }
        ConnectorTimeTravelSpec selector = null;
        for (String key : new String[] {"version", "timestamp", "tag", "branch"}) {
            if (!params.containsKey(key)) {
                continue;
            }
            String value = required(params, key, NAME);
            if (selector != null) {
                throw new DorisConnectorException("version, timestamp, tag and branch are mutually exclusive");
            }
            switch (key) {
                case "version":
                    selector = value.matches("[0-9]+") ? ConnectorTimeTravelSpec.snapshotId(value)
                            : ConnectorTimeTravelSpec.versionRef(value);
                    break;
                case "timestamp":
                    selector = ConnectorTimeTravelSpec.timestamp(value, value.matches("[0-9]+"));
                    break;
                case "tag":
                    selector = ConnectorTimeTravelSpec.tag(value);
                    break;
                case "branch":
                    selector = ConnectorTimeTravelSpec.branch(value);
                    break;
                default:
                    throw new IllegalStateException(key);
            }
        }
        timeTravel = Optional.ofNullable(selector);
        topK = parseLong(params.getOrDefault("top_k", "10"), "top_k", 1, MAX_CANDIDATES);
        offset = parseLong(params.getOrDefault("offset", "0"), "offset", 0, MAX_CANDIDATES - topK);
        filter = Optional.ofNullable(params.get("filter"));
        if (filter.isPresent()) {
            validateAndEncodeSqlFilter(filter.get());
        }
        prefilter = params.containsKey("prefilter") && parseBoolean(params.get("prefilter"), "prefilter");
        String metricName = params.getOrDefault("metric", "l2").toLowerCase(Locale.ROOT);
        TVectorMetric metric;
        if ("l2".equals(metricName)) {
            metric = TVectorMetric.L2;
        } else if ("dot".equals(metricName) || "dot_product".equals(metricName) || "inner_product".equals(metricName)) {
            metric = TVectorMetric.DOT_PRODUCT;
        } else {
            throw new DorisConnectorException("vector_search supports only l2 and dot metrics");
        }
        TVectorSearchParams vector = new TVectorSearchParams().setColumn(required(params, "column", NAME))
                .setQueryVector(encodeQuery(required(params, "query_vector", NAME)))
                .setMetric(metric).setTopK(topK + offset).setOffset(0);
        TVectorSearchOptions options = new TVectorSearchOptions();
        if (params.containsKey("nprobes")) {
            options.setNprobes((int) parseLong(params.get("nprobes"), "nprobes", 1, Integer.MAX_VALUE));
        }
        if (params.containsKey("refine_factor")) {
            options.setRefineFactor((int) parseLong(params.get("refine_factor"), "refine_factor", 1,
                    MAX_CANDIDATES / (topK + offset)));
        }
        if (params.containsKey("use_index")) {
            options.setUseIndex(parseBoolean(params.get("use_index"), "use_index"));
        }
        request = new TExternalSearchRequest().setSchemaVersion(1)
                .setSearchQuery(TExternalSearchQuery.vector_search(vector)).setVectorSearchOptions(options);
    }

    Optional<ConnectorSearchFilter> engineFilter() {
        return filter.map(sql -> new ConnectorSearchFilter(sql, prefilter
                ? ConnectorSearchFilter.Placement.BEFORE_SEARCH : ConnectorSearchFilter.Placement.AFTER_MERGE));
    }

    private static TSearchVector encodeQuery(String json) {
        try {
            JsonArray array = JsonParser.parseString(json).getAsJsonArray();
            if (array.size() == 0) {
                throw new DorisConnectorException("query_vector must not be empty");
            }
            ByteBuffer values = ByteBuffer.allocate(Math.multiplyExact(array.size(), Float.BYTES))
                    .order(ByteOrder.LITTLE_ENDIAN);
            for (JsonElement element : array) {
                if (!element.isJsonPrimitive() || !element.getAsJsonPrimitive().isNumber()
                        || !Float.isFinite(element.getAsFloat())) {
                    throw new DorisConnectorException("query_vector requires finite, non-null FLOAT coordinates");
                }
                values.putFloat(element.getAsFloat());
            }
            return new TSearchVector().setElementType(TVectorElementType.FLOAT32)
                    .setDimension(array.size()).setValues(values.array());
        } catch (DorisConnectorException e) {
            throw e;
        } catch (RuntimeException e) {
            throw new DorisConnectorException("Invalid query_vector JSON array", e);
        }
    }

    private static String required(Map<String, String> params, String key, String functionName) {
        String value = params.get(key);
        if (value == null || value.trim().isEmpty()) {
            throw new DorisConnectorException(
                    "Missing required " + functionName + "() property '" + key + "'");
        }
        return value.trim();
    }

    private static long parseLong(String value, String property, long min, long max) {
        try {
            long parsed = Long.parseLong(value);
            if (parsed < min || parsed > max) {
                throw new DorisConnectorException("'" + property + "' must be between "
                        + min + " and " + max);
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new DorisConnectorException("'" + property + "' must be an integer", e);
        }
    }

    private static boolean parseBoolean(String value, String property) {
        if ("true".equalsIgnoreCase(value)) {
            return true;
        }
        if ("false".equalsIgnoreCase(value)) {
            return false;
        }
        throw new DorisConnectorException("'" + property + "' must be 'true' or 'false'");
    }

    private static byte[] validateAndEncodeSqlFilter(String filter) {
        if (filter == null || filter.trim().isEmpty()) {
            throw new DorisConnectorException("'filter' must not be empty");
        }
        if (filter.indexOf('\0') >= 0) {
            throw new DorisConnectorException("'filter' must not contain an embedded NUL byte");
        }
        return filter.getBytes(StandardCharsets.UTF_8);
    }
}
