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

package org.apache.doris.statistics.analysis;

import org.apache.doris.statistics.analysis.AnalysisInfo.AnalysisMethod;
import org.apache.doris.statistics.analysis.AnalysisInfo.AnalysisType;
import org.apache.doris.statistics.analysis.AnalysisInfo.JobType;

import com.google.gson.annotations.SerializedName;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

public class ColStatsMeta {

    @SerializedName("updateTime")
    public long updatedTime;

    // Only a completed ANALYZE can establish provenance. A manual value or a pre-upgrade
    // record has no such proof, even after another column clears the table-wide override.
    @SerializedName("collectionTime")
    volatile CollectionTime collectionTime;

    /** The cached SQL DATETIME and its instant, published together for one column. */
    static final class CollectionTime {
        private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss")
                .withResolverStyle(ResolverStyle.STRICT);

        @SerializedName("local")
        private final String local;
        @SerializedName("millis")
        private final long millis;
        @SerializedName("fieldId")
        private final int fieldId;

        private CollectionTime(String local, long millis, int fieldId) {
            this.fieldId = fieldId;
            this.local = local;
            this.millis = millis;
        }

        static CollectionTime from(String value, ZoneId zone, int fieldId) {
            if (value == null) {
                return null;
            }
            try {
                LocalDateTime local = LocalDateTime.parse(value, FORMAT);
                List<ZoneOffset> offsets = zone.getRules().getValidOffsets(local);
                // A local time in a DST gap or overlap cannot identify a unique instant.
                return offsets.size() == 1
                        ? new CollectionTime(value, local.toInstant(offsets.get(0)).toEpochMilli(), fieldId) : null;
            } catch (DateTimeParseException e) {
                return null;
            }
        }
    }

    public boolean matchesField(String cachedTime, int fieldId) {
        CollectionTime time = collectionTime;
        return time != null && time.local.equals(cachedTime) && fieldId > 0 && time.fieldId == fieldId;
    }

    /** Cache refresh and metadata replay are independent. Only compare matching results. */
    public boolean collectedBefore(String cachedTime, long sourceMillis) {
        CollectionTime time = collectionTime;
        return time != null && cachedTime != null && cachedTime.equals(time.local)
                && time.millis > 0 && time.millis / 1000 < sourceMillis / 1000;
    }

    @SerializedName("method")
    public AnalysisMethod analysisMethod;

    @SerializedName("type")
    public AnalysisType analysisType;

    @SerializedName("queriedTimes")
    public final AtomicLong queriedTimes = new AtomicLong();

    // TODO: For column that manually analyzed, we should use same analyze method as user specified.
    @SerializedName("trigger")
    public JobType jobType;

    @SerializedName("updatedRows")
    public long updatedRows;

    @SerializedName("rowCount")
    public long rowCount;

    @SerializedName("tv")
    public long tableVersion;

    @SerializedName("pur")
    public ConcurrentMap<Long, Long> partitionUpdateRows = new ConcurrentHashMap<>();

    public ColStatsMeta(long updatedTime, AnalysisMethod analysisMethod, AnalysisType analysisType,
                        JobType jobType, long queriedTimes, long rowCount, long updatedRows,
                        long tableVersion, Map<Long, Long> partitionUpdateRows) {
        this.updatedTime = updatedTime;
        this.analysisMethod = analysisMethod;
        this.analysisType = analysisType;
        this.jobType = jobType;
        this.queriedTimes.addAndGet(queriedTimes);
        this.updatedRows = updatedRows;
        this.rowCount = rowCount;
        this.tableVersion = tableVersion;
        if (partitionUpdateRows != null) {
            this.partitionUpdateRows.putAll(partitionUpdateRows);
        }
    }
}
