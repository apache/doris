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

package org.apache.doris.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.casting.DefaultValueRow;
import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.table.sink.RowKindGenerator;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.utils.RowKindFilter;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

/** Checks TIMESTAMP_NS values that the writer could store but Doris could not read back unchanged. */
final class PaimonTimestampWriteGuard {
    private static final Timestamp MIN = fromNanos(Long.MIN_VALUE);
    private static final Timestamp MAX = fromNanos(Long.MAX_VALUE);

    @FunctionalInterface
    private interface ValueCheck {
        void check(DataGetters values, int index);
    }

    private static final class FieldCheck {
        private final int index;
        private final boolean nullable;
        private final ValueCheck validator;

        private FieldCheck(int index, boolean nullable, ValueCheck check) {
            this.index = index;
            this.nullable = nullable;
            this.validator = check;
        }
    }

    private final FieldCheck[] fields;
    private final boolean writesOrc;
    private final RowKindFilter filter;

    PaimonTimestampWriteGuard(RowType type, boolean writesOrc, RowKindFilter filter) {
        this.writesOrc = writesOrc;
        this.fields = fieldChecks(type);
        this.filter = filter;
    }

    private static Timestamp fromNanos(long nanos) {
        return Timestamp.fromEpochMillis(Math.floorDiv(nanos, 1_000_000L), (int) Math.floorMod(nanos, 1_000_000L));
    }

    // Compile only paths to nanosecond leaves. Visiting an unrelated array or map can
    // scan every element and materialize entire key or value arrays during validation.
    private FieldCheck[] fieldChecks(RowType type) {
        List<FieldCheck> checks = new ArrayList<>();
        for (int i = 0; i < type.getFieldCount(); i++) {
            DataType field = type.getTypeAt(i);
            ValueCheck check = valueCheck(field);
            if (check != null) {
                checks.add(new FieldCheck(i, field.isNullable(), check));
            }
        }
        return checks.toArray(new FieldCheck[0]);
    }

    void check(InternalRow row, DefaultValueRow defaults, RowKindGenerator generator) {
        if (fields.length == 0) {
            return;
        }
        // A later column or its default may determine the operation. Paimon discards ignored
        // retracts before serialization, so checking timestamps in Arrow would reject valid batches.
        RowKind kind = generator == null ? row.getRowKind()
                : generator.generate(defaults == null ? row : defaults.replaceRow(row));
        if (filter != null && !filter.test(kind)) {
            return;
        }
        for (FieldCheck field : fields) {
            int index = field.index;
            if (!row.isNullAt(index)) {
                field.validator.check(row, index);
            } else if (defaults != null && (field.nullable || kind == RowKind.DELETE)
                    && !defaults.defaultValueRow().isNullAt(index)) {
                // Deduplicate deletes can log a default for a NULL non-key NOT NULL field.
                // Leave the actual row intact for the SDK's own nullability checks.
                field.validator.check(defaults.defaultValueRow(), index);
            }
        }
    }

    static boolean writesOrc(CoreOptions options, boolean primaryKey) {
        // Append writers ignore level overrides. A keyed table can still compact higher runs
        // after num-levels decreases, using either a retained override or the base format.
        if (CoreOptions.FILE_FORMAT_ORC.equals(options.fileFormatString())) {
            return true;
        }
        if (!primaryKey) {
            return false;
        }
        return options.fileFormatPerLevel().entrySet().stream()
                .anyMatch(e -> e.getKey() >= 0 && CoreOptions.FILE_FORMAT_ORC.equals(e.getValue()))
                || (options.changelogProducer() != CoreOptions.ChangelogProducer.NONE
                        && CoreOptions.FILE_FORMAT_ORC.equals(options.changelogFileFormat()));
    }

    private static void checkOrc(Timestamp value) {
        // Paimon's ORC writer converts NTZ through java.sql.Timestamp in the JVM default zone.
        // Gaps normalize to another civil time and ORC-645 aliases negative sub-second millis.
        java.sql.Timestamp encoded = value.toSQLTimestamp();
        if ((encoded.getTime() < 0 && encoded.getTime() > -1000)
                || !encoded.toLocalDateTime().equals(value.toLocalDateTime())) {
            throw new IllegalArgumentException("Paimon ORC cannot preserve TIMESTAMP_NS " + value
                    + " in JVM time zone " + ZoneId.systemDefault() + ". Use Parquet for this value.");
        }
    }

    private ValueCheck valueCheck(DataType type) {
        switch (type.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                int precision = ((TimestampType) type).getPrecision();
                if (precision <= 6) {
                    return null;
                }
                return (values, index) -> {
                    // Arrow narrowing can floor the first instants below Long.MIN_VALUE.
                    // Paimon defaults bypass Arrow altogether and can exceed either JNI bound.
                    Timestamp value = values.getTimestamp(index, precision);
                    if (value.compareTo(MIN) < 0 || value.compareTo(MAX) > 0) {
                        throw new IllegalArgumentException("Paimon TIMESTAMP(" + precision
                                + ") value is outside the TIMESTAMP_NS range");
                    }
                    if (writesOrc) {
                        checkOrc(value);
                    }
                };
            case ARRAY:
                ValueCheck element = valueCheck(((ArrayType) type).getElementType());
                return element == null ? null : (values, index) -> checkArray(values.getArray(index), element);
            case MAP:
                MapType mapType = (MapType) type;
                ValueCheck keys = valueCheck(mapType.getKeyType());
                ValueCheck entries = valueCheck(mapType.getValueType());
                if (keys == null && entries == null) {
                    return null;
                }
                return (values, index) -> {
                    InternalMap map = values.getMap(index);
                    if (keys != null) {
                        checkArray(map.keyArray(), keys);
                    }
                    if (entries != null) {
                        checkArray(map.valueArray(), entries);
                    }
                };
            case ROW:
                RowType rowType = (RowType) type;
                FieldCheck[] children = fieldChecks(rowType);
                if (children.length == 0) {
                    return null;
                }
                return (values, index) -> {
                    InternalRow row = values.getRow(index, rowType.getFieldCount());
                    for (FieldCheck child : children) {
                        if (!row.isNullAt(child.index)) {
                            child.validator.check(row, child.index);
                        }
                    }
                };
            default:
                return null;
        }
    }

    private static void checkArray(InternalArray values, ValueCheck check) {
        for (int i = 0; i < values.size(); ++i) {
            if (!values.isNullAt(i)) {
                check.check(values, i);
            }
        }
    }
}
