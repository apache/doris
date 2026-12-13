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

package org.apache.doris.analysis;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.util.Iterator;
import java.util.Objects;

/** Immutable analyzer names for the three-argument MATCH predicates. */
public final class MatchOptions {
    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final String indexAnalyzer;
    private final String searchAnalyzer;

    private MatchOptions(String indexAnalyzer, String searchAnalyzer) {
        this.indexAnalyzer = indexAnalyzer;
        this.searchAnalyzer = searchAnalyzer;
    }

    /** Parse a constant options object without Jackson's scalar-to-string coercion. */
    public static MatchOptions parse(String json) {
        JsonNode options;
        try {
            options = MAPPER.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid MATCH options JSON: " + e.getOriginalMessage(), e);
        }
        if (!options.isObject() || options.isEmpty()) {
            throw new IllegalArgumentException("MATCH requires a non-empty JSON object with "
                    + "index_analyzer or search_analyzer");
        }
        for (Iterator<String> keys = options.fieldNames(); keys.hasNext();) {
            String key = keys.next();
            if (!"index_analyzer".equals(key) && !"search_analyzer".equals(key)) {
                throw new IllegalArgumentException("Unknown MATCH option '" + key
                        + "'. Use index_analyzer or search_analyzer");
            }
        }
        return new MatchOptions(options.has("index_analyzer")
                ? analyzerName("index_analyzer", options.get("index_analyzer")) : null,
                options.has("search_analyzer")
                        ? analyzerName("search_analyzer", options.get("search_analyzer")) : null);
    }

    /** Validate a name without accepting implicit conversions in MATCH or SEARCH. */
    public static String analyzerName(String key, JsonNode value) {
        if (value == null || !value.isTextual() || value.textValue().trim().isEmpty()) {
            throw new IllegalArgumentException(key + " must be a non-empty analyzer name");
        }
        return value.textValue().trim();
    }

    public String getIndexAnalyzer() {
        return indexAnalyzer;
    }

    public String getSearchAnalyzer() {
        return searchAnalyzer;
    }

    public String toJson() {
        ObjectNode json = MAPPER.createObjectNode();
        if (indexAnalyzer != null) {
            json.put("index_analyzer", indexAnalyzer);
        }
        if (searchAnalyzer != null) {
            json.put("search_analyzer", searchAnalyzer);
        }
        return json.toString();
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof MatchOptions)) {
            return false;
        }
        MatchOptions that = (MatchOptions) other;
        return Objects.equals(indexAnalyzer, that.indexAnalyzer) && Objects.equals(searchAnalyzer, that.searchAnalyzer);
    }

    @Override
    public int hashCode() {
        return Objects.hash(indexAnalyzer, searchAnalyzer);
    }
}
