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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.common.AnalysisException;

import org.apache.commons.lang3.math.NumberUtils;

import java.util.Locale;
import java.util.Map;
import java.util.Set;

/** Compaction modes accepted by ADMIN COMPACT TABLE and TABLET. */
public enum CompactionType {
    BASE,
    CUMULATIVE,
    FULL;

    private static final String MAX_SEGMENTS = "max_segments_per_rowset";
    public static final Set<String> PROPERTY_NAMES = Set.of("type", MAX_SEGMENTS);

    static Integer maxSegmentsPerRowset(String type, Map<String, String> properties) throws AnalysisException {
        String value = properties.get(MAX_SEGMENTS);
        if (value == null) {
            return null;
        }
        if (!"full".equals(type)) {
            throw new AnalysisException(MAX_SEGMENTS + " requires compaction type FULL");
        }
        int limit = NumberUtils.toInt(value);
        if (limit <= 0) {
            throw new AnalysisException(MAX_SEGMENTS + " must be a positive 32-bit integer");
        }
        return limit;
    }

    static String normalize(String type) throws AnalysisException {
        try {
            return valueOf(type.toUpperCase(Locale.ROOT)).name().toLowerCase(Locale.ROOT);
        } catch (IllegalArgumentException e) {
            throw new AnalysisException("Unknown compaction type '" + type + "'. Expected BASE/CUMULATIVE/FULL");
        }
    }
}
