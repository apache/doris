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
import com.google.common.collect.Iterables;
import com.google.common.collect.Maps;
import com.google.common.collect.Range;
import com.google.common.collect.RangeMap;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeMap;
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
import java.util.TreeSet;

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
        LocalDateTime endTime;
        switch (timeUnit) {
            case "year":
                return beginTime.plusYears(interval);
            case "quarter":
                return beginTime.plusMonths(interval * 3);
            case "month":
                return beginTime.plusMonths(interval);
            case "week":
                endTime = beginTime.plusDays(interval * 7);
                break;
            case "day":
                endTime = beginTime.plusDays(interval);
                break;
            case "hour":
                endTime = beginTime.plusHours(interval);
                break;
            case "minute":
                endTime = beginTime.plusMinutes(interval);
                break;
            case "second":
                endTime = beginTime.plusSeconds(interval);
                break;
            default:
                return null;
        }
        // Doris year zero is not leap. Java counts Feb 29 even when the result is after it:
        // Feb 27 + one week must end on Mar 6, not Mar 5.
        LocalDateTime skippedDay = LocalDateTime.of(0, 2, 29, 0, 0);
        if (beginTime.isBefore(skippedDay) && !endTime.isBefore(skippedDay)) {
            endTime = endTime.plusDays(1);
        }
        return endTime;
    }

    /** Separates metadata reuse from DDL and preserves the expected RANGE bounds until result lookup. */
    public static class AutoPartitionPlan {
        private final Map<String, PartitionKeyDesc> descriptions = Maps.newHashMap();
        private final Map<String, Range<PartitionKey>> expectedRanges = Maps.newHashMap();
        private final Map<String, Set<PartitionKey>> expectedListKeys = Maps.newHashMap();

        public Set<String> getNewPartitionNames() {
            return descriptions.keySet();
        }

        // Materialize only after the service checks the current partition count. Auto-bucket
        // sizing can scan history and fetch Cloud visible versions for each new partition.
        public Map<String, AddPartitionOp> buildAddPartitionOps(OlapTable table) throws AnalysisException {
            Map<String, AddPartitionOp> operations = Maps.newHashMap();
            for (Map.Entry<String, PartitionKeyDesc> entry : descriptions.entrySet()) {
                operations.put(entry.getKey(), buildAddPartitionOp(
                        table, table.getPartitionInfo().getType(), entry.getKey(), entry.getValue()));
            }
            return operations;
        }

        // The caller holds the table read lock through validation and tablet snapshot creation.
        public Set<Long> getPartitionIds(OlapTable table) throws AnalysisException {
            Set<String> names = new HashSet<>(descriptions.keySet());
            names.addAll(expectedRanges.keySet());
            names.addAll(expectedListKeys.keySet());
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
                Set<PartitionKey> expectedKeys = expectedListKeys.get(name);
                if (expectedKeys != null) {
                    // Scan current members once and stop as soon as the requested subset is found.
                    Set<PartitionKey> unmatchedKeys = new HashSet<>(expectedKeys);
                    for (PartitionKey key : ((ListPartitionItem) table.getPartitionInfo()
                            .getItem(partition.getId())).getItems()) {
                        unmatchedKeys.remove(key);
                        if (unmatchedKeys.isEmpty()) {
                            break;
                        }
                    }
                    if (!unmatchedKeys.isEmpty()) {
                        throw new AnalysisException("Keys of partition " + name + " of table " + table.getId()
                                + " changed during automatic partition creation; retry the load");
                    }
                }
                ids.add(partition.getId());
            }
            return ids;
        }
    }

    public static AutoPartitionPlan planAutomaticPartitions(
            OlapTable olapTable, ArrayList<List<TNullableStringLiteral>> partitionValues, PartitionInfo partitionInfo)
            throws AnalysisException {
        return planAutomaticPartitions(olapTable, partitionValues, partitionInfo, null);
    }

    public static AutoPartitionPlan planAutomaticPartitions(OlapTable olapTable,
            ArrayList<List<TNullableStringLiteral>> partitionValues, PartitionInfo partitionInfo,
            List<List<TNullableStringLiteral>> originalPartitionValues) throws AnalysisException {
        AutoPartitionPlan result = new AutoPartitionPlan();
        ArrayList<Expr> partitionExprs = partitionInfo.getPartitionExprs();
        PartitionType partitionType = partitionInfo.getType();
        List<Column> partitionColumn = partitionInfo.getPartitionColumns();
        boolean hasStringType = partitionColumn.stream().anyMatch(column -> column.getType().isStringType());
        boolean hasTimestampTz = partitionColumn.stream().anyMatch(column -> column.getType().isTimeStampTz());
        PartitionLookup lookup = hasTimestampTz ? new PartitionLookup(olapTable, partitionInfo) : null;
        FunctionIntervalInfo intervalInfo = getFunctionIntervalInfo(partitionExprs, partitionType);
        if (originalPartitionValues != null) {
            if (!hasTimestampTz || partitionType != PartitionType.RANGE
                    || !"date_trunc".equals(intervalInfo.fnName)) {
                throw new AnalysisException("Original partition values require TIMESTAMPTZ date_trunc RANGE");
            }
            if (originalPartitionValues.size() != partitionValues.size()
                    || originalPartitionValues.stream().anyMatch(row -> row.size() != 1)) {
                throw new AnalysisException("Original partition values must align with single-column RANGE values");
            }
        }
        Set<String> filterPartitionValues = new HashSet<String>();

        // Different rows in one bucket can need different gaps. Deduplicate original keys,
        // not floors, when the writer provides them; old requests retain their boundary semantics.
        for (List<TNullableStringLiteral> partitionValueList
                : originalPartitionValues == null ? partitionValues : originalPartitionValues) {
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
                if (originalPartitionValues != null) {
                    // A preceding row can already have planned this bucket. Reuse its interval
                    // before reparsing or formatting bounds for every remaining row in the batch.
                    String coveringName = lookup.ranges.get(typedKey);
                    if (coveringName != null) {
                        result.expectedRanges.put(coveringName, lookup.fullRanges.get(coveringName));
                        continue;
                    }
                }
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
                if (originalPartitionValues != null) {
                    // Writers preserve legacy session floors for old FE. Use the original UTC
                    // instant here so all writers resolve the same bucket and ADD name.
                    beginLocalDateTime = timestampTzDateTrunc((DateLiteral) beginDateTime, intervalInfo.timeUnit);
                    beginDateTime = new DateLiteral(beginLocalDateTime, partitionColumnType);
                }
                partitionName += String.format(DATETIME_NAME_FORMATTER,
                        beginLocalDateTime.getYear(), beginLocalDateTime.getMonthValue(),
                        beginLocalDateTime.getDayOfMonth(), beginLocalDateTime.getHour(),
                        beginLocalDateTime.getMinute(), beginLocalDateTime.getSecond());
                LocalDateTime rangeStart = isMinimumTimeStampNs(beginDateTime)
                        && "date_trunc".equals(intervalInfo.fnName)
                        ? dateTrunc(beginLocalDateTime, intervalInfo.timeUnit) : beginLocalDateTime;
                // The first UTC week is clamped to Jan 1. Its next Monday is Jan 2 in
                // Doris's non-leap year-zero calendar, rather than seven days after the clamp.
                if (partitionColumnType.isTimeStampTz() && "date_trunc".equals(intervalInfo.fnName)
                        && "week".equals(intervalInfo.timeUnit)
                        && beginLocalDateTime.equals(LocalDateTime.of(0, 1, 1, 0, 0))) {
                    rangeStart = beginLocalDateTime.minusDays((((DateLiteral) beginDateTime).daynr() + 5) % 7);
                }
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
                    String existingName = lookup.listNames.get(typedKey);
                    if (existingName == null) {
                        partitionName = lookup.allocateName(partitionName);
                        lookup.listNames.put(typedKey, partitionName);
                    } else {
                        partitionName = existingName;
                    }
                    result.expectedListKeys.computeIfAbsent(partitionName, key -> new HashSet<>()).add(typedKey);
                    if (existingName != null) {
                        continue;
                    }
                }
            } else {
                throw new AnalysisException("now only support range and list partition");
            }

            Map<String, PartitionKeyDesc> descriptions = Maps.newHashMap();
            if (partitionType == PartitionType.RANGE && partitionColumn.get(0).getType().isTimeStampTz()
                    && "date_trunc".equalsIgnoreCase(intervalInfo.fnName)) {
                descriptions = timestampTzRangePartitions(lookup, partitionInfo, partitionName, partitionKeyDesc,
                        result, originalPartitionValues == null ? null : typedKey);
            } else {
                descriptions.put(partitionName, partitionKeyDesc);
            }
            result.descriptions.putAll(descriptions);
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

    /** One request-local index; Catalog still checks uniqueness under its publication write lock. */
    private static class PartitionLookup {
        private final Map<PartitionKey, String> listNames = Maps.newHashMap();
        private final RangeMap<PartitionKey, String> ranges = TreeRangeMap.create();
        private final Map<String, Range<PartitionKey>> fullRanges = Maps.newHashMap();
        private final Set<String> occupiedNames = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);

        PartitionLookup(OlapTable table, PartitionInfo info) {
            table.readLock();
            try {
                for (Partition partition : table.getAllPartitions()) {
                    occupiedNames.add(partition.getName());
                }
                for (Map.Entry<Long, PartitionItem> entry : info.getIdToItem(false).entrySet()) {
                    String name = table.getPartition(entry.getKey()).getName();
                    if (info.getType() == PartitionType.LIST) {
                        for (PartitionKey key : ((ListPartitionItem) entry.getValue()).getItems()) {
                            listNames.put(key, name);
                        }
                    } else {
                        addRange(name, ((RangePartitionItem) entry.getValue()).getItems());
                    }
                }
            } finally {
                table.readUnlock();
            }
        }

        void addRange(String name, Range<PartitionKey> range) {
            ranges.put(range, name);
            fullRanges.put(name, range);
        }

        // The key is uncovered. Seek its neighbors without scanning the rest of the bucket.
        Range<PartitionKey> gapContaining(PartitionKey key, Range<PartitionKey> bucket) {
            Range<PartitionKey> gap = bucket;
            Range<PartitionKey> before = Iterables.getFirst(ranges.subRangeMap(Range.lessThan(key))
                    .asDescendingMapOfRanges().keySet(), null);
            if (before != null) {
                gap = gap.intersection(Range.atLeast(before.upperEndpoint()));
            }
            Range<PartitionKey> after = Iterables.getFirst(ranges.subRangeMap(Range.atLeast(key))
                    .asMapOfRanges().keySet(), null);
            if (after != null) {
                gap = gap.intersection(Range.lessThan(after.lowerEndpoint()));
            }
            return gap;
        }

        String allocateName(String baseName) {
            String name = baseName;
            int suffix = 0;
            // A canonical name can belong to another key or to a temporary partition.
            // Reserve planned names too, before any of this request's ADD operations run.
            while (!occupiedNames.add(name)) {
                String ending = "_" + ++suffix;
                name = baseName.substring(0,
                        Math.min(baseName.length(), MAX_PARTITION_NAME_LENGTH - ending.length())) + ending;
            }
            return name;
        }
    }

    private static Map<String, PartitionKeyDesc> timestampTzRangePartitions(PartitionLookup lookup,
            PartitionInfo partitionInfo, String canonicalName, PartitionKeyDesc requestedDesc, AutoPartitionPlan plan,
            PartitionKey originalKey)
            throws AnalysisException {
        Map<String, PartitionKeyDesc> descriptions = Maps.newHashMap();
        List<Column> columns = partitionInfo.getPartitionColumns();
        Range<PartitionKey> requested = Range.closedOpen(
                PartitionKey.createPartitionKey(requestedDesc.getLowerValues(), columns),
                PartitionKey.createPartitionKey(requestedDesc.getUpperValues(), columns));
        Set<Range<PartitionKey>> gaps;
        if (originalKey != null) {
            gaps = Collections.singleton(lookup.gapContaining(originalKey, requested));
        } else {
            RangeSet<PartitionKey> missing = TreeRangeSet.create();
            missing.add(requested);
            for (Map.Entry<Range<PartitionKey>, String> entry
                    : lookup.ranges.subRangeMap(requested).asMapOfRanges().entrySet()) {
                missing.remove(entry.getKey());
                // subRangeMap clips the bounds; validate the original complete range at result lookup.
                plan.expectedRanges.put(entry.getValue(), lookup.fullRanges.get(entry.getValue()));
            }
            gaps = missing.asRanges();
        }
        // Consume lookup views before indexing new gaps. Later rows must reuse planned gaps.
        for (Range<PartitionKey> gap : gaps) {
            String baseName = gap.equals(requested) ? canonicalName
                    : "p" + timestampTzBoundaryName(gap.lowerEndpoint())
                            + "_" + timestampTzBoundaryName(gap.upperEndpoint());
            String name = lookup.allocateName(baseName);
            lookup.addRange(name, gap);
            plan.expectedRanges.put(name, gap);
            descriptions.put(name, timestampTzRangeDescription(gap));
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
        LiteralExpr maximum = partitionColumnType.isTimeStampNs()
                ? new TimeStampNsLiteral(true) : new DateLiteral(partitionColumnType, true);
        // Only an upper-domain overflow means MAXVALUE. An invalid intermediate date
        // such as year-zero Feb 29 must never turn a daily partition into an unbounded range.
        if (dateLiteral.compareLiteral(maximum) > 0) {
            return PartitionValue.MAX_VALUE;
        }
        dateLiteral.checkValueValid();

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

    private static LocalDateTime timestampTzDateTrunc(DateLiteral value, String timeUnit) throws AnalysisException {
        LocalDateTime utc = value.getTimeFormatter();
        LocalDateTime floor = "week".equals(timeUnit)
                ? utc.minusDays((value.daynr() + 5) % 7).withHour(0).withMinute(0).withSecond(0).withNano(0)
                : dateTrunc(utc, timeUnit);
        // Java subtraction crosses Feb 29 in year zero. Doris March 1 belongs to
        // the week starting Feb 27, not the Java result Feb 28.
        LocalDateTime march = LocalDateTime.of(0, 3, 1, 0, 0);
        if ("week".equals(timeUnit) && !utc.isBefore(march) && floor.isBefore(march)) {
            floor = floor.minusDays(1);
        }
        // Doris year zero is not leap, and its first week starts at the type's lower bound.
        LocalDateTime minimum = LocalDateTime.of(0, 1, 1, 0, 0);
        return floor.isBefore(minimum) ? minimum : floor;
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
