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

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.DataProperty;
import org.apache.doris.catalog.DistributionInfo;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.ListPartitionItem;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionKey;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.RangePartitionItem;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.AutoBucketCalculator;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionOp;
import org.apache.doris.thrift.TNullableStringLiteral;

import com.google.common.base.Objects;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class PartitionExprUtil {
    public static final String DATETIME_FORMATTER = "%04d-%02d-%02d %02d:%02d:%02d";
    public static final String DATE_FORMATTER = "%04d-%02d-%02d";
    public static final String DATETIME_NAME_FORMATTER = "%04d%02d%02d%02d%02d%02d";
    private static final Logger LOG = LogManager.getLogger(PartitionExprUtil.class);
    private static final PartitionExprUtil partitionExprUtil = new PartitionExprUtil();
    private static final int MAX_PARTITION_NAME_LENGTH = 50;

    public static FunctionIntervalInfo getFunctionIntervalInfo(ArrayList<Expr> partitionExprs,
            PartitionType partitionType) throws AnalysisException {
        if (partitionType != PartitionType.RANGE) {
            return null;
        }
        if (partitionExprs.size() != 1) {
            throw new AnalysisException("now only support one expr in range partition");
        }

        Expr e = partitionExprs.get(0);
        if (!(e instanceof FunctionCallExpr)) {
            throw new AnalysisException("now range partition only support FunctionCallExpr");
        }
        FunctionCallExpr functionCallExpr = (FunctionCallExpr) e;
        String fnName = functionCallExpr.getFnName().getFunction().toLowerCase();
        String timeUnit;
        long interval;
        if ("date_trunc".equalsIgnoreCase(fnName)) {
            List<Expr> paramsExprs = functionCallExpr.getParams().exprs();
            if (paramsExprs.size() != 2) {
                throw new AnalysisException("date_trunc params exprs size should be 2.");
            }
            Expr param = paramsExprs.get(1);
            if (!(param instanceof StringLiteral)) {
                throw new AnalysisException("date_trunc param of time unit is not string literal.");
            }
            timeUnit = ((StringLiteral) param).getStringValue().toLowerCase();
            interval = 1L;
        } else if (PartitionDesc.RANGE_PARTITION_FUNCTIONS.contains(fnName)) {
            List<Expr> paramsExprs = functionCallExpr.getParams().exprs();
            if (paramsExprs.size() != 3) {
                throw new AnalysisException("date_floor/date_ceil params exprs size should be 3.");
            }
            Expr param = paramsExprs.get(1);
            if (!(param instanceof IntLiteral)) {
                throw new AnalysisException("date_floor/date_ceil param of interval must be int literal.");
            }
            //date_floor(event_day,interval 5 day) ---> day_floor(`event_day`, 5, '0001-01-01 00:00:00')
            String[] splits = fnName.split("_");
            timeUnit = splits[0]; //day
            interval = ((IntLiteral) param).getLongValue(); //5
        } else {
            throw new AnalysisException("now range partition only support date_trunc/date_floor/date_ceil.");
        }
        return partitionExprUtil.new FunctionIntervalInfo(fnName, timeUnit, interval);
    }

    public static DateLiteral getRangeEnd(DateLiteral beginTime, FunctionIntervalInfo intervalInfo)
            throws AnalysisException {
        LocalDateTime endTime = getRangeEnd(beginTime.getTimeFormatter(), intervalInfo);
        return endTime == null ? null : new DateLiteral(endTime, beginTime.getType());
    }

    private static LocalDateTime getRangeEnd(LocalDateTime beginTime, FunctionIntervalInfo intervalInfo) {
        String timeUnit = intervalInfo.timeUnit;
        long interval = intervalInfo.interval;
        switch (timeUnit) {
            case "year":
                return beginTime.plusYears(interval);
            case "quarter":
                return beginTime.plusMonths(interval * 3);
            case "month":
                return beginTime.plusMonths(interval);
            case "week":
                return beginTime.plusDays(interval * 7);
            case "day":
                return beginTime.plusDays(interval);
            case "hour":
                return beginTime.plusHours(interval);
            case "minute":
                return beginTime.plusMinutes(interval);
            case "second":
                return beginTime.plusSeconds(interval);
            default:
                break;
        }
        return null;
    }

    /** Separates metadata reuse from DDL and preserves the expected RANGE bounds until result lookup. */
    public static class AutoPartitionPlan {
        private final Map<String, AddPartitionOp> addPartitionOps = Maps.newHashMap();
        private final Map<String, Range<PartitionKey>> expectedRanges = Maps.newHashMap();

        public Map<String, AddPartitionOp> getAddPartitionOps() {
            return addPartitionOps;
        }

        // The caller holds the table read lock through validation and tablet snapshot creation.
        public Set<Long> getPartitionIds(OlapTable table) throws AnalysisException {
            Set<String> names = new HashSet<>(addPartitionOps.keySet());
            names.addAll(expectedRanges.keySet());
            Set<Long> ids = new HashSet<>();
            for (String name : names) {
                Partition partition = table.getPartition(name, false);
                // Concurrent DDL can occupy a planned name with a temporary partition. ADD IF NOT
                // EXISTS then succeeds without creating a formal partition; never return its tablets.
                if (partition == null) {
                    throw new AnalysisException("Formal partition " + name + " of table " + table.getId()
                            + " was not found after automatic partition creation; retry the load");
                }
                Range<PartitionKey> expected = expectedRanges.get(name);
                if (expected != null && !expected.equals(
                        ((RangePartitionItem) table.getPartitionInfo().getItem(partition.getId())).getItems())) {
                    throw new AnalysisException("Range of partition " + name + " of table " + table.getId()
                            + " changed during automatic partition creation; retry the load");
                }
                ids.add(partition.getId());
            }
            return ids;
        }
    }

    public static AutoPartitionPlan planAutomaticPartitions(
            OlapTable olapTable, ArrayList<List<TNullableStringLiteral>> partitionValues, PartitionInfo partitionInfo)
            throws AnalysisException {
        AutoPartitionPlan result = new AutoPartitionPlan();
        ArrayList<Expr> partitionExprs = partitionInfo.getPartitionExprs();
        PartitionType partitionType = partitionInfo.getType();
        List<Column> partitionColumn = partitionInfo.getPartitionColumns();
        boolean hasStringType = partitionColumn.stream().anyMatch(column -> column.getType().isStringType());
        boolean hasTimestampTz = partitionColumn.stream().anyMatch(column -> column.getType().isTimeStampTz());
        Map<PartitionKey, String> existingListPartitions = partitionType == PartitionType.LIST && hasTimestampTz
                ? timestampTzListPartitionNames(olapTable, partitionInfo) : Collections.emptyMap();
        FunctionIntervalInfo intervalInfo = getFunctionIntervalInfo(partitionExprs, partitionType);
        Set<String> filterPartitionValues = new HashSet<String>();

        for (List<TNullableStringLiteral> partitionValueList : partitionValues) {
            PartitionKeyDesc partitionKeyDesc = null;
            String partitionName = "p";
            ArrayList<String> curPartitionValues = new ArrayList<>();
            for (int i = 0; i < partitionValueList.size(); i++) {
                TNullableStringLiteral tStringLiteral = partitionValueList.get(i);
                if (tStringLiteral.is_null) {
                    if (partitionType == PartitionType.RANGE) {
                        throw new AnalysisException("Can't create partition for NULL Range");
                    }
                    curPartitionValues.add(null);
                } else {
                    curPartitionValues.add(tStringLiteral.value);
                }
            }
            PartitionKey typedKey = null;
            if (hasTimestampTz) {
                List<PartitionValue> rawValues = new ArrayList<>();
                for (String value : curPartitionValues) {
                    rawValues.add(value == null ? new PartitionValue("", true) : new PartitionValue(value));
                }
                // Use the catalog's typed parser: historical offsets such as +08:05:43 are valid.
                // Equivalent instants and fractional precisions must produce the same LIST name.
                typedKey = PartitionKey.createListPartitionKey(rawValues, partitionColumn);
                for (int i = 0; i < curPartitionValues.size(); i++) {
                    if (curPartitionValues.get(i) != null && partitionColumn.get(i).getType().isTimeStampTz()) {
                        curPartitionValues.set(i, typedKey.getKeys().get(i).getStringValue());
                    }
                }
            }
            // Concatenate each string with its length. X means null
            String filterStr = curPartitionValues.stream()
                    .map(s -> (s == null) ? "X" : (s + s.length()))
                    .reduce("", (s1, s2) -> s1 + s2);
            if (filterPartitionValues.contains(filterStr)) {
                continue;
            }
            filterPartitionValues.add(filterStr);
            if (partitionType == PartitionType.RANGE) {
                String beginTime = curPartitionValues.get(0); // have check range type size must be 1
                Type partitionColumnType = partitionColumn.get(0).getType();
                LiteralExpr beginDateTime = DateLiteralUtils.createLiteral(beginTime, partitionColumnType);
                LocalDateTime beginLocalDateTime = beginDateTime instanceof DateLiteral
                        ? ((DateLiteral) beginDateTime).getTimeFormatter()
                        : ((TimeStampNsLiteral) beginDateTime).toLocalDateTime();
                partitionName += String.format(DATETIME_NAME_FORMATTER,
                        beginLocalDateTime.getYear(), beginLocalDateTime.getMonthValue(),
                        beginLocalDateTime.getDayOfMonth(), beginLocalDateTime.getHour(),
                        beginLocalDateTime.getMinute(), beginLocalDateTime.getSecond());
                LocalDateTime rangeStart = isMinimumTimeStampNs(beginDateTime)
                        && "date_trunc".equals(intervalInfo.fnName)
                        ? dateTrunc(beginLocalDateTime, intervalInfo.timeUnit) : beginLocalDateTime;
                LocalDateTime endLocalDateTime = getRangeEnd(rangeStart, intervalInfo);
                LiteralExpr endDateTime = beginDateTime instanceof DateLiteral
                        ? new DateLiteral(endLocalDateTime, beginDateTime.getType())
                        : new TimeStampNsLiteral(endLocalDateTime);
                partitionKeyDesc = createPartitionKeyDescWithRange(beginDateTime, endDateTime, partitionColumnType);
            } else if (partitionType == PartitionType.LIST) {
                List<List<PartitionValue>> listValues = new ArrayList<>();
                List<PartitionValue> inValues = new ArrayList<>();
                for (String value : curPartitionValues) {
                    if (value == null) {
                        inValues.add(new PartitionValue("", true));
                    } else {
                        inValues.add(new PartitionValue(value));
                    }
                }
                listValues.add(inValues);
                partitionKeyDesc = PartitionKeyDesc.createIn(listValues);
                partitionName += getFormatPartitionValue(filterStr);
                if (hasStringType) {
                    if (partitionName.length() > MAX_PARTITION_NAME_LENGTH) {
                        partitionName = partitionName.substring(0, MAX_PARTITION_NAME_LENGTH)
                            + "_" + Integer.toHexString(partitionName.hashCode());
                    }
                }
                if (hasTimestampTz) {
                    partitionName = existingListPartitions.getOrDefault(typedKey, partitionName);
                }
            } else {
                throw new AnalysisException("now only support range and list partition");
            }

            Map<String, PartitionKeyDesc> descriptions = Maps.newHashMap();
            if (partitionType == PartitionType.RANGE && partitionColumn.get(0).getType().isTimeStampTz()
                    && "date_trunc".equalsIgnoreCase(intervalInfo.fnName)) {
                descriptions = timestampTzRangePartitions(olapTable, partitionInfo, partitionName, partitionKeyDesc,
                        result);
            } else {
                descriptions.put(partitionName, partitionKeyDesc);
            }
            for (Map.Entry<String, PartitionKeyDesc> entry : descriptions.entrySet()) {
                if (!result.addPartitionOps.containsKey(entry.getKey())) {
                    result.addPartitionOps.put(entry.getKey(), buildAddPartitionOp(
                            olapTable, partitionType, entry.getKey(), entry.getValue()));
                }
            }
        }
        return result;
    }

    private static AddPartitionOp buildAddPartitionOp(OlapTable olapTable, PartitionType partitionType,
            String partitionName, PartitionKeyDesc partitionKeyDesc) throws AnalysisException {
        Map<String, String> partitionProperties = Maps.newHashMap();
        DistributionInfo defaultDistributionInfo = olapTable.getDefaultDistributionInfo();
        DistributionDesc distributionDesc = defaultDistributionInfo.toDistributionDesc();
        if (olapTable.isAutoBucket() && partitionType == PartitionType.RANGE) {
            // Use unified auto bucket calculator
            AutoBucketCalculator.AutoBucketContext context = new AutoBucketCalculator.AutoBucketContext(
                    olapTable, partitionName, partitionName, false,
                    defaultDistributionInfo.getBucketNum());

            int bucketsNum = AutoBucketCalculator.calculateAutoBucketsWithBoundsCheck(context);

            // Only update distribution if calculation was successful (bucketsNum != default)
            if (bucketsNum != defaultDistributionInfo.getBucketNum()) {
                if (defaultDistributionInfo.getType() == DistributionInfo.DistributionInfoType.HASH) {
                    HashDistributionInfo hashDistributionInfo = (HashDistributionInfo) defaultDistributionInfo;
                    List<String> distColumnNames = new ArrayList<>();
                    for (Column distributionColumn : hashDistributionInfo.getDistributionColumns()) {
                        distColumnNames.add(distributionColumn.getName());
                    }
                    distributionDesc = new HashDistributionDesc(bucketsNum, distColumnNames);
                } else {
                    distributionDesc = new RandomDistributionDesc(bucketsNum);
                }
            }
        }

        SinglePartitionDesc singleRangePartitionDesc = new SinglePartitionDesc(true, partitionName,
                partitionKeyDesc, partitionProperties);
        // iff table's storage medium is not equal default storage medium,
        // should add storage medium in partition properties
        if (!DataProperty.DEFAULT_STORAGE_MEDIUM.equals(olapTable.getStorageMedium())) {
            partitionProperties.put(PropertyAnalyzer.PROPERTIES_STORAGE_MEDIUM,
                    olapTable.getStorageMedium().name());
        }
        AddPartitionOp addPartitionClause = new AddPartitionOp(
                singleRangePartitionDesc.translateToPartitionDefinition(),
                distributionDesc.toDistributionDescriptor(), partitionProperties, false);
        return addPartitionClause;
    }

    private static Map<PartitionKey, String> timestampTzListPartitionNames(OlapTable table,
            PartitionInfo partitionInfo) {
        Map<PartitionKey, String> names = Maps.newHashMap();
        table.readLock();
        try {
            // Older writers named partitions with their local offset. Reuse the same key even
            // when that persisted partition's name differs from today's UTC spelling.
            // Scan formal history once per request, not once per missing key. ADD still checks
            // uniqueness under the publication write lock if metadata changes after this snapshot.
            for (Map.Entry<Long, PartitionItem> entry : partitionInfo.getIdToItem(false).entrySet()) {
                String name = table.getPartition(entry.getKey()).getName();
                for (PartitionKey key : ((ListPartitionItem) entry.getValue()).getItems()) {
                    names.put(key, name);
                }
            }
            return names;
        } finally {
            table.readUnlock();
        }
    }

    private static Map<String, PartitionKeyDesc> timestampTzRangePartitions(OlapTable table,
            PartitionInfo partitionInfo, String canonicalName, PartitionKeyDesc requestedDesc, AutoPartitionPlan plan)
            throws AnalysisException {
        List<Column> columns = partitionInfo.getPartitionColumns();
        Range<PartitionKey> requested = Range.closedOpen(
                PartitionKey.createPartitionKey(requestedDesc.getLowerValues(), columns),
                PartitionKey.createPartitionKey(requestedDesc.getUpperValues(), columns));
        RangeSet<PartitionKey> missing = TreeRangeSet.create();
        missing.add(requested);
        Map<String, PartitionKeyDesc> descriptions = Maps.newHashMap();
        table.readLock();
        try {
            for (Map.Entry<Long, PartitionItem> entry : partitionInfo.getIdToItem(false).entrySet()) {
                Range<PartitionKey> existing = ((RangePartitionItem) entry.getValue()).getItems();
                if (requested.isConnected(existing) && !requested.intersection(existing).isEmpty()) {
                    missing.remove(existing);
                    // Return reused tablets without DDL or another auto-bucket history scan.
                    plan.expectedRanges.put(table.getPartition(entry.getKey()).getName(), existing);
                }
            }
            // A legacy range [08:00,16:00) leaves two gaps. Both can contain missing rows.
            for (Range<PartitionKey> gap : missing.asRanges()) {
                String baseName = gap.equals(requested) ? canonicalName
                        : "p" + timestampTzBoundaryName(gap.lowerEndpoint())
                                + "_" + timestampTzBoundaryName(gap.upperEndpoint());
                String name = baseName;
                int suffix = 0;
                // ADD IF NOT EXISTS checks both namespaces. A temporary partition may already
                // own the deterministic name, while a formal partition can own a suffix too.
                while (table.checkPartitionNameExist(name)
                        || (plan.expectedRanges.containsKey(name) && !plan.expectedRanges.get(name).equals(gap))) {
                    String ending = "_" + ++suffix;
                    name = baseName.substring(0,
                            Math.min(baseName.length(), MAX_PARTITION_NAME_LENGTH - ending.length())) + ending;
                }
                plan.expectedRanges.put(name, gap);
                descriptions.put(name, timestampTzRangeDescription(gap));
            }
        } finally {
            table.readUnlock();
        }
        return descriptions;
    }

    private static PartitionKeyDesc timestampTzRangeDescription(Range<PartitionKey> range) {
        return PartitionKeyDesc.createFixed(
                Collections.singletonList(timestampTzPartitionValue(range.lowerEndpoint())),
                Collections.singletonList(timestampTzPartitionValue(range.upperEndpoint())));
    }

    private static PartitionValue timestampTzPartitionValue(PartitionKey key) {
        return key.isMaxValue() ? PartitionValue.MAX_VALUE
                : new PartitionValue(key.getKeys().get(0).getStringValue());
    }

    private static String timestampTzBoundaryName(PartitionKey key) {
        if (key.isMaxValue()) {
            return "max";
        }
        DateLiteral literal = (DateLiteral) key.getKeys().get(0);
        LocalDateTime dateTime = literal.getTimeFormatter();
        return String.format("%04d%02d%02d%02d%02d%02d%06d", dateTime.getYear(), dateTime.getMonthValue(),
                dateTime.getDayOfMonth(), dateTime.getHour(), dateTime.getMinute(), dateTime.getSecond(),
                literal.getMicrosecond());
    }

    private static PartitionKeyDesc createPartitionKeyDescWithRange(LiteralExpr beginDateTime,
            LiteralExpr endDateTime, Type partitionColumnType) throws AnalysisException {
        PartitionValue lowerValue = getPartitionFromDate(partitionColumnType, beginDateTime);
        PartitionValue upperValue = getPartitionFromDate(partitionColumnType, endDateTime);
        return PartitionKeyDesc.createFixed(
                Collections.singletonList(lowerValue),
                Collections.singletonList(upperValue));
    }

    private static PartitionValue getPartitionFromDate(Type partitionColumnType, LiteralExpr dateLiteral)
            throws AnalysisException {
        // check out of range.
        try {
            // if lower than range, parse will error. so if hits here, the only possiblility
            // is rounding to beyond the limit
            dateLiteral.checkValueValid();
        } catch (AnalysisException e) {
            return PartitionValue.MAX_VALUE;
        }

        if (isMinimumTimeStampNs(dateLiteral) || partitionColumnType.isTimeStampTz()) {
            return new PartitionValue(dateLiteral.getStringValue());
        }

        LocalDateTime dateTime = dateLiteral instanceof DateLiteral
                ? ((DateLiteral) dateLiteral).getTimeFormatter()
                : ((TimeStampNsLiteral) dateLiteral).toLocalDateTime();
        String timeString;
        if (partitionColumnType.isDate() || partitionColumnType.isDateV2()) {
            timeString = String.format(DATE_FORMATTER, dateTime.getYear(), dateTime.getMonthValue(),
                    dateTime.getDayOfMonth());
        } else if (partitionColumnType.isDatetime() || partitionColumnType.isDatetimeV2()
                || partitionColumnType.isTimeStampNs()) {
            timeString = String.format(DATETIME_FORMATTER,
                    dateTime.getYear(), dateTime.getMonthValue(), dateTime.getDayOfMonth(),
                    dateTime.getHour(), dateTime.getMinute(), dateTime.getSecond());
        } else {
            throw new AnalysisException(
                    "not support range partition with column type : " + partitionColumnType.toString());
        }

        return new PartitionValue(timeString);
    }

    private static boolean isMinimumTimeStampNs(LiteralExpr value) {
        return value instanceof TimeStampNsLiteral
                && ((Number) value.getRealValue()).longValue() == Long.MIN_VALUE;
    }

    private static LocalDateTime dateTrunc(LocalDateTime value, String timeUnit) throws AnalysisException {
        switch (timeUnit) {
            case "year":
                return LocalDateTime.of(value.getYear(), 1, 1, 0, 0);
            case "quarter":
                return LocalDateTime.of(value.getYear(), (value.getMonthValue() - 1) / 3 * 3 + 1, 1, 0, 0);
            case "month":
                return LocalDateTime.of(value.getYear(), value.getMonthValue(), 1, 0, 0);
            case "week":
                return value.minusDays(value.getDayOfWeek().getValue() - 1L)
                        .withHour(0).withMinute(0).withSecond(0).withNano(0);
            case "day":
                return value.withHour(0).withMinute(0).withSecond(0).withNano(0);
            case "hour":
                return value.withMinute(0).withSecond(0).withNano(0);
            case "minute":
                return value.withSecond(0).withNano(0);
            case "second":
                return value.withNano(0);
            default:
                throw new AnalysisException("Unsupported date_trunc time unit: " + timeUnit);
        }
    }

    private static String getFormatPartitionValue(String value) {
        StringBuilder sb = new StringBuilder();
        // When the value is negative
        if (value.length() > 0 && value.charAt(0) == '-') {
            sb.append("_");
        }
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')) {
                sb.append(ch);
            } else {
                int unicodeValue = value.codePointAt(i);
                String unicodeString = Integer.toHexString(unicodeValue);
                sb.append(unicodeString);
            }
        }
        return sb.toString();
    }

    public class FunctionIntervalInfo {
        public String fnName;
        public String timeUnit;
        public long interval;

        public FunctionIntervalInfo(String fnName, String timeUnit, long interval) {
            this.fnName = fnName;
            this.timeUnit = timeUnit;
            this.interval = interval;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            FunctionIntervalInfo that = (FunctionIntervalInfo) o;
            return interval == that.interval && Objects.equal(fnName, that.fnName)
                    && Objects.equal(timeUnit, that.timeUnit);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(fnName, timeUnit, interval);
        }
    }
}
