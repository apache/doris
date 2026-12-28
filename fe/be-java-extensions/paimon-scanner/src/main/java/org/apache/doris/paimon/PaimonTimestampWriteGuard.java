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
import org.apache.paimon.types.DataTypeChecks;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.utils.RowKindFilter;

import java.time.ZoneId;
import java.util.stream.IntStream;

/** Checks TIMESTAMP_NS values that the writer could store but Doris could not read back unchanged. */
final class PaimonTimestampWriteGuard {
    private static final Timestamp MIN = fromNanos(Long.MIN_VALUE);
    private static final Timestamp MAX = fromNanos(Long.MAX_VALUE);

    private final RowType type;
    private final int[] fields;
    private final boolean writesOrc;
    private final RowKindFilter filter;

    PaimonTimestampWriteGuard(RowType type, boolean writesOrc, RowKindFilter filter) {
        this.type = type;
        this.fields = IntStream.range(0, type.getFieldCount()).filter(i -> hasNanos(type.getTypeAt(i))).toArray();
        this.writesOrc = writesOrc;
        this.filter = filter;
    }

    private static Timestamp fromNanos(long nanos) {
        return Timestamp.fromEpochMillis(Math.floorDiv(nanos, 1_000_000L), (int) Math.floorMod(nanos, 1_000_000L));
    }

    private static boolean hasNanos(DataType type) {
        if (type instanceof TimestampType) {
            return ((TimestampType) type).getPrecision() > 6;
        }
        return (type instanceof RowType || type instanceof ArrayType || type instanceof MapType)
                && DataTypeChecks.getNestedTypes(type).stream().anyMatch(PaimonTimestampWriteGuard::hasNanos);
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
        for (int index : fields) {
            DataType field = type.getTypeAt(index);
            if (!row.isNullAt(index)) {
                checkValue(row, index, field);
            } else if (defaults != null && (field.isNullable() || kind == RowKind.DELETE)) {
                // Deduplicate deletes can log a default for a NULL non-key NOT NULL field.
                // Leave the actual row intact for the SDK's own nullability checks.
                checkValue(defaults.defaultValueRow(), index, field);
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

    private void checkValue(DataGetters values, int index, DataType type) {
        if (values.isNullAt(index)) {
            return;
        }
        switch (type.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                int precision = ((TimestampType) type).getPrecision();
                if (precision > 6) {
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
                }
                break;
            case ARRAY:
                checkArray(values.getArray(index), ((ArrayType) type).getElementType());
                break;
            case MAP:
                InternalMap map = values.getMap(index);
                MapType mapType = (MapType) type;
                checkArray(map.keyArray(), mapType.getKeyType());
                checkArray(map.valueArray(), mapType.getValueType());
                break;
            case ROW:
                RowType rowType = (RowType) type;
                InternalRow row = values.getRow(index, rowType.getFieldCount());
                for (int i = 0; i < rowType.getFieldCount(); ++i) {
                    checkValue(row, i, rowType.getTypeAt(i));
                }
                break;
            default:
                break;
        }
    }

    private void checkArray(InternalArray values, DataType type) {
        for (int i = 0; i < values.size(); ++i) {
            checkValue(values, i, type);
        }
    }
}
