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
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.util.AutoBucketCalculator;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionOp;
import org.apache.doris.thrift.TNullableStringLiteral;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Objects;
import com.google.common.base.Preconditions;
import com.google.common.collect.Maps;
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
    // exists in java.time's calendar but not in BE's, see plusSecondsInBeCalendar
    private static final LocalDateTime YEAR_ZERO_LEAP_DAY = LocalDateTime.of(0, 2, 29, 0, 0);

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
                return plusSecondsInBeCalendar(beginTime, interval * 7 * 86400L);
            case "day":
                return plusSecondsInBeCalendar(beginTime, interval * 86400L);
            case "hour":
                return plusSecondsInBeCalendar(beginTime, interval * 3600L);
            case "minute":
                return plusSecondsInBeCalendar(beginTime, interval * 60L);
            case "second":
                return plusSecondsInBeCalendar(beginTime, interval);
            default:
                break;
        }
        return null;
    }

    public static Map<String, AddPartitionOp> getAddPartitionClauseFromPartitionValues(
            OlapTable olapTable, ArrayList<List<TNullableStringLiteral>> partitionValues, PartitionInfo partitionInfo)
            throws AnalysisException {
        Map<String, AddPartitionOp> result = Maps.newHashMap();
        ArrayList<Expr> partitionExprs = partitionInfo.getPartitionExprs();
        PartitionType partitionType = partitionInfo.getType();
        List<Column> partitionColumn = partitionInfo.getPartitionColumns();
        boolean hasStringType = partitionColumn.stream().anyMatch(column -> column.getType().isStringType());
        FunctionIntervalInfo intervalInfo = getFunctionIntervalInfo(partitionExprs, partitionType);
        Set<String> filterPartitionValues = new HashSet<String>();

        for (List<TNullableStringLiteral> partitionValueList : partitionValues) {
            PartitionKeyDesc partitionKeyDesc = null;
            String partitionName = "p";
            ArrayList<String> curPartitionValues = new ArrayList<>();
            for (TNullableStringLiteral tStringLiteral : partitionValueList) {
                if (tStringLiteral.is_null) {
                    curPartitionValues.add(null);
                } else {
                    curPartitionValues.add(tStringLiteral.value);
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
                LiteralExpr beginDateTime = beginTime == null
                        ? getNullRangeBegin(partitionColumnType)
                        : DateLiteralUtils.createLiteral(beginTime, partitionColumnType);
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
                LocalDateTime endLocalDateTime = isMinimumDate(beginDateTime, partitionColumnType)
                        ? getFirstBoundaryAfterMinimum(intervalInfo)
                        : getRangeEnd(rangeStart, intervalInfo);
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
            } else {
                throw new AnalysisException("now only support range and list partition");
            }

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
            result.put(partitionName, addPartitionClause);
        }
        return result;
    }

    /**
     * The start of the range partition that holds NULL values of a nullable AUTO RANGE PARTITION column.
     *
     * <p>A range partition orders NULL below every value, so NULL belongs to the first range: the one that
     * starts at the type's minimum (0000-01-01 for date types). A lower bound equal to MIN_VALUE reaches BE
     * without a start key, which BE reads as "no lower bound", so the NULL rows route to that partition. It is
     * the same partition a row holding the minimum value would create (for example p00000101000000), so the two
     * never conflict. CREATE TABLE allows a nullable AUTO RANGE PARTITION column only for these date types.
     */
    private static LiteralExpr getNullRangeBegin(Type partitionColumnType) throws AnalysisException {
        Preconditions.checkState(partitionColumnType.isDate() || partitionColumnType.isDateV2()
                || partitionColumnType.isDatetime() || partitionColumnType.isDatetimeV2(),
                "NULL value of AUTO RANGE PARTITION column type %s", partitionColumnType);
        String minValue = (partitionColumnType.isDate() || partitionColumnType.isDateV2())
                ? "0000-01-01" : "0000-01-01 00:00:00";
        return DateLiteralUtils.createLiteral(minValue, partitionColumnType);
    }

    private static boolean isMinimumDate(LiteralExpr begin, Type partitionColumnType) {
        return (partitionColumnType.isDate() || partitionColumnType.isDateV2()
                || partitionColumnType.isDatetime() || partitionColumnType.isDatetimeV2())
                && begin.isMinValue();
    }

    /**
     * The end of the range partition that starts at the type's minimum 0000-01-01: the first boundary of the
     * partition function's buckets after the minimum, as BE computes them.
     *
     * <p>BE routes a row by the partition function's value, and FE builds every other partition as
     * [bucket start, bucket start + interval). The minimum is not always a bucket start: in BE's calendar
     * 0000-01-01 is a Sunday, so date_trunc(.., 'week') cannot step back to a Monday and leaves it unchanged,
     * while the first full week starts on 0000-01-02. date_floor and date_ceil count their buckets from
     * 0001-01-01 00:00:00, so a multi-unit bucket need not start at 0000-01-01 either. Ending this partition
     * at minimum + interval would then overlap the first bucket's partition and catch rows of that bucket,
     * so it ends at that bucket's start instead. For the units whose buckets start at the minimum this is
     * minimum + interval, as before.
     */
    @VisibleForTesting
    static LocalDateTime getFirstBoundaryAfterMinimum(FunctionIntervalInfo intervalInfo)
            throws AnalysisException {
        // date_trunc's buckets are the one-unit buckets that date_floor counts from 0001-01-01 00:00:00.
        long period = "date_trunc".equals(intervalInfo.fnName) ? 1L : intervalInfo.interval;
        Preconditions.checkState(period > 0, "AUTO RANGE PARTITION interval %s", period);
        String unit = intervalInfo.timeUnit;
        if ("week".equals(unit)) {
            unit = "day";
            period *= 7;
        } else if ("quarter".equals(unit)) {
            unit = "month";
            period *= 3;
        }
        // Units from the minimum 0000-01-01 to the bucket origin 0001-01-01. BE's calendar gives year 0
        // 365 days (see plusSecondsInBeCalendar).
        long unitsToOrigin;
        long secondsPerUnit;
        switch (unit) {
            case "year":
                unitsToOrigin = 1L;
                secondsPerUnit = 0L;
                break;
            case "month":
                unitsToOrigin = 12L;
                secondsPerUnit = 0L;
                break;
            case "day":
                unitsToOrigin = 365L;
                secondsPerUnit = 86400L;
                break;
            case "hour":
                unitsToOrigin = 365L * 24;
                secondsPerUnit = 3600L;
                break;
            case "minute":
                unitsToOrigin = 365L * 24 * 60;
                secondsPerUnit = 60L;
                break;
            case "second":
                unitsToOrigin = 365L * 24 * 60 * 60;
                secondsPerUnit = 1L;
                break;
            default:
                throw new AnalysisException("Unsupported AUTO RANGE PARTITION time unit: " + intervalInfo.timeUnit);
        }
        // Buckets start at origin - k * period. The first one after the minimum lies this many units after it,
        // in [1, period].
        long unitsAfterMinimum = unitsToOrigin - (unitsToOrigin - 1) / period * period;
        if (secondsPerUnit == 0L) {
            long months = "year".equals(unit) ? unitsAfterMinimum * 12 : unitsAfterMinimum;
            return LocalDateTime.of(0, 1, 1, 0, 0).plusMonths(months);
        }
        return plusSecondsInBeCalendar(LocalDateTime.of(0, 1, 1, 0, 0), unitsAfterMinimum * secondsPerUnit);
    }

    /**
     * {@code begin} plus {@code seconds}, counted in BE's calendar. java.time (proleptic Gregorian) makes year 0
     * a leap year, but BE's calendar (calc_daynr, is_leap) gives it 365 days and no 0000-02-29, so BE never
     * produces that date and its buckets after it start one day later than java.time counts. A range that
     * crosses 0000-02-29 therefore ends a day later; every other date is the same in both calendars.
     */
    private static LocalDateTime plusSecondsInBeCalendar(LocalDateTime begin, long seconds) {
        LocalDateTime end = begin.plusSeconds(seconds);
        return begin.isBefore(YEAR_ZERO_LEAP_DAY) && !end.isBefore(YEAR_ZERO_LEAP_DAY) ? end.plusDays(1) : end;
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

        // Preserve the UTC offset so partition analysis cannot reinterpret the boundary
        // in the FE thread's session time zone.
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
                || partitionColumnType.isTimeStampNs()
                || partitionColumnType.isTimeStampTz()) {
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
