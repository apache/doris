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

package org.apache.doris.mtmv;

import org.apache.doris.nereids.parser.NereidsParser;

import com.google.common.collect.ImmutableMap;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

/**
 * Immutable parsed representation of an MTMV's {@code refresh_hints} property.
 * Keeps the raw property string alongside parsed hint payloads so {@link org.apache.doris.catalog.MTMV}
 * can cache parsed results and future hint types can be added without changing callers.
 */
public class MTMVRefreshHints {
    public static final MTMVRefreshHints EMPTY = new MTMVRefreshHints("", ImmutableMap.of());

    private final String rawHints;
    private final Map<String, String> sessionVariables;

    private MTMVRefreshHints(String rawHints, Map<String, String> sessionVariables) {
        this.rawHints = rawHints;
        this.sessionVariables = ImmutableMap.copyOf(sessionVariables);
    }

    public static MTMVRefreshHints parse(String rawHints) {
        if (StringUtils.isEmpty(rawHints)) {
            return EMPTY;
        }
        return new MTMVRefreshHints(rawHints, NereidsParser.parseRefreshHints(rawHints));
    }

    public String getRawHints() {
        return rawHints;
    }

    public Map<String, String> getSessionVariables() {
        return sessionVariables;
    }

    public boolean isEmpty() {
        return sessionVariables.isEmpty();
    }
}
