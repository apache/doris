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

import org.apache.doris.jni.spi.utils.TypeNativeBytes;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;

import java.time.ZoneId;

/** Checks TIMESTAMP_NS values that the writer could store but Doris could not read back unchanged. */
final class PaimonTimestampWriteGuard {
    private PaimonTimestampWriteGuard() {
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

    static void checkOrc(Timestamp value) {
        // Paimon's ORC writer converts NTZ through java.sql.Timestamp in the JVM default zone.
        // Gaps normalize to another civil time and ORC-645 aliases negative sub-second millis.
        java.sql.Timestamp encoded = value.toSQLTimestamp();
        if ((encoded.getTime() < 0 && encoded.getTime() > -1000)
                || !encoded.toLocalDateTime().equals(value.toLocalDateTime())) {
            throw new IllegalArgumentException("Paimon ORC cannot preserve TIMESTAMP_NS " + value
                    + " in JVM time zone " + ZoneId.systemDefault() + ". Use Parquet for this value.");
        }
    }

    static void checkDefault(DataGetters values, int index, DataType type, boolean writesOrc) {
        if (values.isNullAt(index)) {
            return;
        }
        switch (type.getTypeRoot()) {
            case TIMESTAMP_WITHOUT_TIME_ZONE:
                int precision = ((TimestampType) type).getPrecision();
                if (precision > 6) {
                    // Defaults are already narrowed by Paimon, but can exceed either JNI boundary.
                    Timestamp value = values.getTimestamp(index, precision);
                    try {
                        TypeNativeBytes.convertToTimestampNs(value.toLocalDateTime());
                    } catch (ArithmeticException e) {
                        throw new IllegalArgumentException("Paimon TIMESTAMP(" + precision
                                + ") default is outside the TIMESTAMP_NS range", e);
                    }
                    if (writesOrc) {
                        checkOrc(value);
                    }
                }
                break;
            case ARRAY:
                checkArray(values.getArray(index), ((ArrayType) type).getElementType(), writesOrc);
                break;
            case MAP:
                InternalMap map = values.getMap(index);
                MapType mapType = (MapType) type;
                checkArray(map.keyArray(), mapType.getKeyType(), writesOrc);
                checkArray(map.valueArray(), mapType.getValueType(), writesOrc);
                break;
            case ROW:
                RowType rowType = (RowType) type;
                InternalRow row = values.getRow(index, rowType.getFieldCount());
                for (int i = 0; i < rowType.getFieldCount(); ++i) {
                    checkDefault(row, i, rowType.getTypeAt(i), writesOrc);
                }
                break;
            default:
                break;
        }
    }

    private static void checkArray(InternalArray values, DataType type, boolean writesOrc) {
        for (int i = 0; i < values.size(); ++i) {
            checkDefault(values, i, type, writesOrc);
        }
    }
}
