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

package org.apache.doris.nereids.trees.expressions.literal;

import org.apache.doris.analysis.LiteralExpr;
import org.apache.doris.common.util.TimeZoneParser;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.exceptions.UnboundException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.executable.DateTimeExtractAndTransform;
import org.apache.doris.nereids.trees.expressions.literal.format.DateTimeChecker;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.util.DateUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Preconditions;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Objects;

/**
 * timstamptz literal for nereids
 */
public class TimestampTzLiteral extends DateTimeLiteral {

    public static final TimestampTzLiteral USE_IN_FLOOR_CEIL
            = new TimestampTzLiteral(0001L, 01L, 01L, 0L, 0L, 0L, 0L);

    private static final Logger LOG = LogManager.getLogger(TimestampTzLiteral.class);

    public TimestampTzLiteral(String s) {
        this(TimeStampTzType.forTypeFromString(s), s);
    }

    public TimestampTzLiteral(TimeStampTzType dateType, String s) {
        super(dateType, s);
        roundMicroSecond(dateType.getScale());
    }

    public TimestampTzLiteral(long year, long month, long day, long hour, long minute, long second) {
        super(TimeStampTzType.SYSTEM_DEFAULT, year, month, day, hour, minute, second, 0);
    }

    public TimestampTzLiteral(long year, long month, long day, long hour, long minute, long second, long microSecond) {
        super(TimeStampTzType.forTypeFromMicroSeconds(microSecond),
                year, month, day, hour, minute, second, microSecond);
    }

    public TimestampTzLiteral(TimeStampTzType dateType,
            long year, long month, long day, long hour, long minute, long second, long microSecond) {
        super(dateType, year, month, day, hour, minute, second, microSecond);
        roundMicroSecond(dateType.getScale());
    }

    /**
     * Build a TIMESTAMPTZ literal from a session-local datetime string.
     * Strings with an explicit zone/offset keep their own timezone semantics;
     * strings without one are interpreted in the current session timezone and converted to UTC.
     */
    public static TimestampTzLiteral fromSessionTimeZone(TimeStampTzType dateType, String s) {
        return fromTimeZone(dateType, s, getSessionTimeZone());
    }

    /**
     * fromSessionTimeZone
     */
    public static TimestampTzLiteral fromSessionTimeZone(TimeStampTzType dateType, DateTimeV2Literal literal) {
        return fromTimeZone(dateType, literal, getSessionTimeZone());
    }

    /**
     * Build a TIMESTAMPTZ literal from a datetime string, explicitly specifying the source timezone.
     * Strings with an explicit zone/offset keep their own timezone semantics;
     * strings without one are converted from the given timeZone to UTC.
     * @param timeZone Fallback timezone used only when the string has no explicit offset
     */
    public static TimestampTzLiteral fromTimeZone(TimeStampTzType dateType, String s, String timeZone) {
        if (DateTimeChecker.hasTimeZone(s)) {
            return new TimestampTzLiteral(dateType, s);
        }
        // Parse at the target scale before applying the zone. An intermediate
        // DATETIMEV2(6) can round .4999996 to .500000 and cause a second carry.
        TimestampTzLiteral local = new TimestampTzLiteral(dateType, s);
        return fromLocalDateTime(dateType, local.toJavaDateType(), timeZone);
    }

    /**
     * Build a TIMESTAMPTZ literal from a DateTimeV2Literal, explicitly specifying the source timezone.
     */
    public static TimestampTzLiteral fromTimeZone(TimeStampTzType dateType, DateTimeV2Literal literal,
            String timeZone) {
        // Round before the zone lookup, as BE does. Rounding 02:59:59.9 to seconds
        // reaches 03:00 in New York, which is outside the gap on 2024-03-10.
        DateTimeV2Literal rounded = new DateTimeV2Literal(DateTimeV2Type.of(dateType.getScale()),
                literal.year, literal.month, literal.day, literal.hour, literal.minute,
                literal.second, literal.microSecond);
        return fromLocalDateTime(dateType, rounded.toJavaDateType(), timeZone);
    }

    private static TimestampTzLiteral fromLocalDateTime(TimeStampTzType dateType,
            LocalDateTime local, String timeZone) {
        LocalDateTime utc = toUtc(local,
                TimeZoneParser.parse(timeZone, TimeZoneParser.Usage.SESSION));
        return new TimestampTzLiteral(dateType,
                utc.getYear(), utc.getMonthValue(), utc.getDayOfMonth(),
                utc.getHour(), utc.getMinute(), utc.getSecond(), utc.getNano() / 1000);
    }

    /**
     * Convert TIMESTAMPTZ input to UTC. Preserve its position within a time zone gap.
     * Use the shared gap and overlap policy in {@link DateUtils#convertLocalToInstant}.
     */
    static LocalDateTime toUtc(LocalDateTime localDateTime, ZoneId zone) {
        return LocalDateTime.ofInstant(DateUtils.convertLocalToInstant(localDateTime, zone), ZoneOffset.UTC);
    }

    private static String getSessionTimeZone() {
        ConnectContext context = ConnectContext.get();
        if (context == null && LOG.isDebugEnabled()) {
            LOG.debug("context is null, session time zone is fallback to UTC");
        }
        return context == null ? "UTC" : context.getSessionVariable().timeZone;
    }

    @Override
    public TimeStampTzType getDataType() throws UnboundException {
        return (TimeStampTzType) super.getDataType();
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitTimestampTzLiteral(this, context);
    }

    @Override
    public LiteralExpr toLegacyLiteral() {
        return new org.apache.doris.analysis.DateLiteral(year, month, day, hour, minute, second, microSecond,
                getDataType().toCatalogDataType());
    }

    @Override
    public double getDouble() {
        return super.getDouble() + microSecond / 1000000.0;
    }

    @Override
    public String toString() {
        return getStringValue();
    }

    @Override
    public String getStringValue() {
        return toLegacyLiteral().getStringValue();
    }

    @Override
    protected Expression uncheckedCastTo(DataType targetType) throws AnalysisException {
        if (this.dataType.equals(targetType)) {
            return this;
        }
        if (targetType.isTimeStampTzType()) {
            return new TimestampTzLiteral((TimeStampTzType) targetType,
                    year, month, day, hour, minute, second, microSecond);
        } else if (targetType.isCharType()) {
            String desc = getStringValueInSessionTimeZone();
            if (((CharType) targetType).getLen() >= desc.length()) {
                return new CharLiteral(desc, ((CharType) targetType).getLen());
            }
        } else if (targetType.isVarcharType()) {
            return new VarcharLiteral(getStringValueInSessionTimeZone(), ((VarcharType) targetType).getLen());
        } else if (targetType instanceof StringType) {
            return new StringLiteral(getStringValueInSessionTimeZone());
        } else if (targetType instanceof TimeStampNsType) {
            DateTimeV2Literal dtV2Lit = new DateTimeV2Literal(DateTimeV2Type.MAX,
                    year, month, day, hour, minute, second, microSecond);
            dtV2Lit = (DateTimeV2Literal) DateTimeExtractAndTransform.convertTz(
                    dtV2Lit, new StringLiteral("UTC"),
                    new StringLiteral(getSessionTimeZone()));
            return new TimeStampNsLiteral(dtV2Lit.getYear(), dtV2Lit.getMonth(), dtV2Lit.getDay(),
                    dtV2Lit.getHour(), dtV2Lit.getMinute(), dtV2Lit.getSecond(),
                    dtV2Lit.getMicroSecond() * 1000L);
        } else if (targetType.isDateTimeV2Type()) {
            DateTimeV2Literal dtV2Lit = new DateTimeV2Literal((DateTimeV2Type) targetType,
                    year, month, day, hour, minute, second, microSecond);
            dtV2Lit = (DateTimeV2Literal) (DateTimeExtractAndTransform.convertTz(
                    dtV2Lit,
                    new StringLiteral("UTC"),
                    new StringLiteral(getSessionTimeZone())));
            return dtV2Lit;
        }
        throw new AnalysisException(String.format("Cast from %s to %s not supported", this, targetType));
    }

    private String getStringValueInSessionTimeZone() {
        ZoneId sessionZone = DateUtils.getTimeZone();
        ZonedDateTime localDateTime = toJavaDateType().atZone(ZoneId.of("UTC")).withZoneSameInstant(sessionZone);
        if (localDateTime.getYear() < 0 || localDateTime.getYear() > 9999) {
            // Defer to BE in both modes; CastException would incorrectly fold non-strict casts to NULL.
            throw new AnalysisException("TIMESTAMPTZ local year is outside [0, 9999]");
        }
        String offset = localDateTime.getOffset().getId();
        if ("Z".equals(offset)) {
            offset = "+00:00";
        }
        return formatDateTime(localDateTime.toLocalDateTime()) + offset;
    }

    private String formatDateTime(LocalDateTime dateTime) {
        String base = String.format("%04d-%02d-%02d %02d:%02d:%02d", dateTime.getYear(),
                dateTime.getMonthValue(), dateTime.getDayOfMonth(), dateTime.getHour(),
                dateTime.getMinute(), dateTime.getSecond());
        int scale = getDataType().getScale();
        if (scale <= 0) {
            return base;
        }
        long scaledMicroSecond = (dateTime.getNano() / 1000)
                / (int) Math.pow(10, TimeStampTzType.MAX_SCALE - scale);
        return base + "." + String.format("%0" + scale + "d", scaledMicroSecond);
    }

    /** Add calendar days in the session timezone, retaining the local time of day. */
    public Expression plusDays(long days) {
        // Predicate movement relies on zero days being an identity even when the local
        // display year of a valid UTC boundary value is outside [0, 9999].
        if (days == 0) {
            return this;
        }
        ZoneId zone = TimeZoneParser.parse(getSessionTimeZone(), TimeZoneParser.Usage.SESSION);
        ZonedDateTime local = toJavaDateType().atOffset(ZoneOffset.UTC).atZoneSameInstant(zone);
        LocalDateTime target = local.toLocalDateTime().plusDays(days);
        // Like BE, reject local years outside [0, 9999], even when UTC is representable.
        if (isDateOutOfRange(local.toLocalDateTime()) || isDateOutOfRange(target)) {
            throw new AnalysisException("datetime out of range: " + target);
        }
        // Keep the original offset in an overlap and shift gap input by the gap length,
        // matching BE lookup.pre: New York's 2024-03-10 02:30 becomes 03:30.
        return fromJavaDateType(LocalDateTime.ofInstant(
                ZonedDateTime.ofLocal(target, zone, local.getOffset()).toInstant(), ZoneOffset.UTC), getScale());
    }

    /**
     * plusDayHour
     */
    public Expression plusDayHour(VarcharLiteral dayHour) {
        String stringValue = dayHour.getStringValue().trim();

        if (!stringValue.matches("[0-9\\-\\s]+")) {
            throw new NotSupportedException("Invalid time format");
        }

        String[] split = stringValue.split("\\s+");
        if (split.length != 2) {
            throw new NotSupportedException("Invalid time format");
        }

        String day = split[0];
        String hour = split[1];

        try {
            long days = Long.parseLong(day);
            boolean dayPositive = days >= 0;

            long hours = Long.parseLong(hour);

            if (dayPositive) {
                hours = Math.abs(hours);
            } else {
                hours = -Math.abs(hours);
            }

            return fromJavaDateType(toJavaDateType()
                .plusDays(days)
                .plusHours(hours), getDataType().getScale());
        } catch (NumberFormatException e) {
            return new NullLiteral(dataType);
        }
    }

    /**
     * plusDaySecond
     */
    public Expression plusDaySecond(VarcharLiteral daySecond) {
        String stringValue = daySecond.getStringValue().trim();

        if (!stringValue.matches("[0-9:\\-\\s]+")) {
            return new NullLiteral(dataType);
        }

        String[] split = stringValue.split("\\s+");
        if (split.length != 2) {
            return new NullLiteral(dataType);
        }

        String day = split[0];
        String[] hourMinuteSecond = split[1].split(":");

        if (hourMinuteSecond.length != 3) {
            return new NullLiteral(dataType);
        }

        try {
            long days = Long.parseLong(day);
            boolean dayPositive = days >= 0;

            long hours = Long.parseLong(hourMinuteSecond[0]);
            long minutes = Long.parseLong(hourMinuteSecond[1]);
            long seconds = Long.parseLong(hourMinuteSecond[2]);

            if (dayPositive) {
                hours = Math.abs(hours);
                minutes = Math.abs(minutes);
                seconds = Math.abs(seconds);
            } else {
                hours = -Math.abs(hours);
                minutes = -Math.abs(minutes);
                seconds = -Math.abs(seconds);
            }

            return fromJavaDateType(toJavaDateType()
                .plusDays(days)
                .plusHours(hours)
                .plusMinutes(minutes)
                .plusSeconds(seconds), getDataType().getScale());
        } catch (NumberFormatException e) {
            return new NullLiteral(dataType);
        }
    }

    /**
     * plusMinuteSecond
     */
    public Expression plusMinuteSecond(VarcharLiteral minuteSecond) {
        String stringValue = minuteSecond.getStringValue().trim();

        if (!stringValue.matches("[0-9\\-:\\s]+")) {
            return new NullLiteral(dataType);
        }

        String[] split = stringValue.split(":");
        if (split.length != 2) {
            return new NullLiteral(dataType);
        }

        String minute = split[0].trim();
        String second = split[1].trim();

        try {
            long minutes = Long.parseLong(minute);
            boolean minutePositive = minutes >= 0;

            long seconds = Long.parseLong(second);

            if (minutePositive) {
                seconds = Math.abs(seconds);
            } else {
                seconds = -Math.abs(seconds);
            }

            return fromJavaDateType(toJavaDateType()
                .plusMinutes(minutes)
                .plusSeconds(seconds), getDataType().getScale());
        } catch (NumberFormatException e) {
            return new NullLiteral(dataType);
        }
    }

    /**
     * plusSecondMicrosecond
     */
    public Expression plusSecondMicrosecond(VarcharLiteral secondMicrosecond) {
        String stringValue = secondMicrosecond.getStringValue().trim();

        if (!stringValue.matches("[0-9\\-\\.\\s]+")) {
            return new NullLiteral(dataType);
        }

        String[] split = stringValue.split("\\.");
        if (split.length != 2) {
            return new NullLiteral(dataType);
        }

        String second = split[0].trim();
        String microsecond = split[1].trim();

        try {
            long seconds = Long.parseLong(second);
            boolean secondPositive = seconds >= 0;

            long microseconds = Long.parseLong(microsecond);
            int microsecondLen = microsecond.startsWith("-") ? microsecond.length() - 1 : microsecond.length();
            if (microsecondLen < 6) {
                microseconds *= Math.pow(10, 6 - microsecondLen);
            }

            if (secondPositive) {
                microseconds = Math.abs(microseconds);
            } else {
                microseconds = -Math.abs(microseconds);
            }

            return fromJavaDateType(toJavaDateType()
                .plusSeconds(seconds)
                .plusNanos(Math.multiplyExact(microseconds, 1000L)), getDataType().getScale());
        } catch (NumberFormatException e) {
            return new NullLiteral(dataType);
        }
    }

    public Expression plusMonths(long months) {
        return fromJavaDateType(toJavaDateType().plusMonths(months), getDataType().getScale());
    }

    public Expression plusWeeks(long weeks) {
        return fromJavaDateType(toJavaDateType().plusWeeks(weeks), getDataType().getScale());
    }

    /**
     * Add calendar years in the session time zone and return the UTC result.
     */
    public Expression plusYears(long years) {
        // Use the session date for calendar years. For example, 2024-02-29 00:00 in
        // +08:00 must become 2025-02-28 00:00, although its UTC date is February 28.
        ZoneId zone = TimeZoneParser.parse(getSessionTimeZone(), TimeZoneParser.Usage.SESSION);
        ZonedDateTime local = toJavaDateType().atZone(ZoneOffset.UTC).withZoneSameInstant(zone);
        LocalDateTime target = local.toLocalDateTime().plusYears(years);
        // Java treats year zero as leap; Doris clamps its February 29 to February 28.
        // Clamp locally: converting the invalid date first can produce a valid UTC date.
        if (target.getYear() == 0 && target.getMonthValue() == 2 && target.getDayOfMonth() == 29) {
            target = target.withDayOfMonth(28);
        }
        // The BE requires valid local dates as well as a valid UTC result.
        // For example, 9999-12-31 20:00 UTC is in local year 10000 in +08:00.
        // UTC 0000-03-01 04:00 in -08:00 also has an invalid local leap day.
        if (isDateOutOfRange(local.toLocalDateTime()) || isDateOutOfRange(target)
                || checkDate(local.getYear(), local.getMonthValue(), local.getDayOfMonth())) {
            throw new AnalysisException("datetime out of range in time zone " + zone);
        }
        Instant result;
        // Keep the input offset if the target time occurs twice. Adding zero years
        // must keep the same instant in both parts of the repeated hour.
        if (zone.getRules().getValidOffsets(target).contains(local.getOffset())) {
            result = target.toInstant(local.getOffset());
        } else {
            // Use the BE rule for a changed offset or a time skipped by a DST change.
            result = ZonedDateTime.ofLocal(target, zone, local.getOffset()).toInstant();
        }
        return fromJavaDateType(LocalDateTime.ofInstant(result, ZoneOffset.UTC), getDataType().getScale());
    }

    public Expression plusHours(long hours) {
        return fromJavaDateType(toJavaDateType().plusHours(hours), getDataType().getScale());
    }

    public Expression plusMinutes(long minutes) {
        return fromJavaDateType(toJavaDateType().plusMinutes(minutes), getDataType().getScale());
    }

    public Expression plusSeconds(long seconds) {
        return fromJavaDateType(toJavaDateType().plusSeconds(seconds), getDataType().getScale());
    }

    // When performing addition or subtraction with MicroSeconds, the precision must be set to 6 to display it
    // completely. use multiplyExact to be aware of multiplication overflow possibility.
    public TimestampTzLiteral plusMicroSeconds(long microSeconds) {
        return fromJavaDateType(toJavaDateType().plusNanos(Math.multiplyExact(microSeconds, 1000L)), 6);
    }

    public Expression plusMilliSeconds(long microSeconds) {
        return plusMicroSeconds(Math.multiplyExact(microSeconds, 1000L));
    }

    public int getScale() {
        return ((TimeStampTzType) dataType).getScale();
    }

    public int commonScale(TimestampTzLiteral other) {
        return (int) Math.max(getScale(), other.getScale());
    }

    /**
     * roundCeiling
     */
    public TimestampTzLiteral roundCeiling(int newScale) {
        long remain = Double.valueOf(microSecond % (Math.pow(10, 6 - newScale))).longValue();
        long newMicroSecond = microSecond;
        long newSecond = second;
        long newMinute = minute;
        long newHour = hour;
        long newDay = day;
        long newMonth = month;
        long newYear = year;
        if (remain != 0) {
            newMicroSecond = Double
                    .valueOf((microSecond + (int) (Math.pow(10, 6 - newScale)))
                            / (int) (Math.pow(10, 6 - newScale)) * (Math.pow(10, 6 - newScale)))
                    .longValue();
        }
        if (newMicroSecond > MAX_MICROSECOND) {
            newMicroSecond %= newMicroSecond;
            Expression plus1Second = this.plusSeconds(1);
            if (plus1Second.isNullLiteral()) {
                throw new AnalysisException("round ceil datetime literal (" + toString() + ", "
                        + newScale + ") is out of range");
            }
            TimestampTzLiteral result = (TimestampTzLiteral) plus1Second;
            newSecond = result.second;
            newMinute = result.minute;
            newHour = result.hour;
            newDay = result.day;
            newMonth = result.month;
            newYear = result.year;
        }
        return new TimestampTzLiteral(TimeStampTzType.of(newScale), newYear, newMonth, newDay,
                newHour, newMinute, newSecond, newMicroSecond);
    }

    public TimestampTzLiteral roundFloor(int newScale) {
        return new TimestampTzLiteral(TimeStampTzType.of(newScale), year, month, day, hour, minute, second,
                microSecond / (int) Math.pow(10, 6 - newScale) * (int) Math.pow(10, 6 - newScale));
    }

    @Override
    protected void roundMicroSecond(int scale) {
        Preconditions.checkArgument(scale >= 0 && scale <= DateTimeV2Type.MAX_SCALE,
                "invalid datetime v2 scale: %s", scale);
        double factor = Math.pow(10, 6 - scale);

        this.microSecond = Math.round(this.microSecond / factor) * (int) factor;

        if (this.microSecond >= 1000000) {
            // Use internal fields directly instead of parsing getStringValue(),
            // because getStringValue() includes a timezone suffix (+00:00) that
            // the parent class's DATE_TIME_FORMATTER_TO_MICRO_SECOND cannot parse.
            LocalDateTime localDateTime = LocalDateTime.of(
                    (int) year, (int) month, (int) day,
                    (int) hour, (int) minute, (int) second).plusSeconds(1);
            this.year = localDateTime.getYear();
            this.month = localDateTime.getMonthValue();
            this.day = localDateTime.getDayOfMonth();
            this.hour = localDateTime.getHour();
            this.minute = localDateTime.getMinute();
            this.second = localDateTime.getSecond();
            this.microSecond -= 1000000;
        }
        if (checkRange() || checkDate(year, month, day)) {
            throw new AnalysisException("datetime literal [" + toString() + "] is out of range");
        }
    }

    public static Expression fromJavaDateType(LocalDateTime dateTime) {
        return fromJavaDateType(dateTime, 6);
    }

    /**
     * convert java LocalDateTime object to TimeStampTzTypeLiteral object.
     */
    public static TimestampTzLiteral fromJavaDateType(LocalDateTime dateTime, int precision) {
        long value = (long) Math.pow(10, TimeStampTzType.MAX_SCALE - precision);
        if (isDateOutOfRange(dateTime)) {
            throw new AnalysisException("datetime out of range" + dateTime.toString());
        }
        return new TimestampTzLiteral(TimeStampTzType.of(precision), dateTime.getYear(),
                        dateTime.getMonthValue(), dateTime.getDayOfMonth(), dateTime.getHour(),
                        dateTime.getMinute(), dateTime.getSecond(),
                        (dateTime.getNano() / 1000) / value * value);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        if (!super.equals(o)) {
            return false;
        }
        TimestampTzLiteral literal = (TimestampTzLiteral) o;
        return Objects.equals(dataType, literal.dataType) && Objects.equals(microSecond, literal.microSecond);
    }
}
