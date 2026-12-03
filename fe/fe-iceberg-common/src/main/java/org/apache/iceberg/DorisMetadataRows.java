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

package org.apache.iceberg;

import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntPredicate;

/** Keyless, self-contained metadata batches; no IO or encryption manager is serialized to a backend. */
public final class DorisMetadataRows {
    public static final long MAX_ROW_BYTES = 4L << 20;

    private DorisMetadataRows() {
    }

    public static DataTask task(Schema schema, List<StructLike> rows) {
        return task(schema, rows, 0);
    }

    /** Keep batch ordinals in task identity even when projected row values are identical. */
    public static DataTask task(Schema schema, List<StructLike> rows, long batchOrdinal) {
        DataFile file = DataFiles.builder(PartitionSpec.unpartitioned())
                .withPath("iceberg-metadata-batch-" + batchOrdinal)
                .withFileSizeInBytes(0).withRecordCount(rows.size()).withFormat(FileFormat.METADATA).build();
        return new StaticDataTask(file, schema, schema, rows.toArray(new StructLike[0]));
    }

    public static CopiedRow copy(StructLike row, Schema schema) {
        return copy(row, schema, keyFieldFilter(schema));
    }

    public static CopiedRow copy(StructLike row, Schema schema, IntPredicate keyFields) {
        Budget budget = new Budget();
        return new CopiedRow(copyStruct(row, schema.asStruct(), budget, keyFields),
                MAX_ROW_BYTES - budget.remaining);
    }

    /** Resolve canonical key carriers in the original metadata schema before scan projection. */
    public static IntPredicate keyFieldFilter(Schema metadataSchema) {
        Types.NestedField root = metadataSchema.asStruct().field("key_metadata");
        Types.NestedField dataFile = metadataSchema.asStruct().field("data_file");
        Types.NestedField nested = dataFile != null && dataFile.type().isStructType()
                ? dataFile.type().asStructType().field("key_metadata") : null;
        // IDs are local to the metadata schema: FILES metrics can use 519; ALL_MANIFESTS keys use 19.
        return id -> (root != null && root.type().typeId() == Type.TypeID.BINARY && root.fieldId() == id)
                || (nested != null && nested.type().typeId() == Type.TypeID.BINARY && nested.fieldId() == id);
    }

    /** A detached row and its conservative allocation charge for bounded metadata batching. */
    public static final class CopiedRow {
        private final StructLike row;
        private final long bytes;

        private CopiedRow(StructLike row, long bytes) {
            this.row = row;
            this.bytes = bytes;
        }

        public StructLike row() {
            return row;
        }

        public long bytes() {
            return bytes;
        }
    }

    private static StructLike copyStruct(StructLike row, Types.StructType type, Budget budget, IntPredicate keyFields) {
        budget.charge(32L + 8L * type.fields().size());
        Object[] values = new Object[type.fields().size()];
        for (int index = 0; index < values.length; index++) {
            Types.NestedField field = type.fields().get(index);
            if (!keyFields.test(field.fieldId())) {
                values[index] = copyValue(row.get(index, Object.class), field.type(), budget, keyFields);
            }
        }
        return StaticDataTask.Row.of(values);
    }

    private static Object copyValue(Object value, Type type, Budget budget, IntPredicate keyFields) {
        if (value == null) {
            return null;
        }
        switch (type.typeId()) {
            case STRUCT:
                return copyStruct((StructLike) value, type.asStructType(), budget, keyFields);
            case LIST:
                List<?> list = (List<?>) value;
                budget.charge(32L + 8L * list.size());
                List<Object> copiedList = new ArrayList<>(list.size());
                for (Object element : list) {
                    copiedList.add(copyValue(element, type.asListType().elementType(), budget, keyFields));
                }
                return copiedList;
            case MAP:
                Map<?, ?> map = (Map<?, ?>) value;
                budget.charge(64L + 48L * map.size());
                Map<Object, Object> copiedMap = new LinkedHashMap<>();
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    copiedMap.put(copyValue(entry.getKey(), type.asMapType().keyType(), budget, keyFields),
                            copyValue(entry.getValue(), type.asMapType().valueType(), budget, keyFields));
                }
                return copiedMap;
            case STRING:
                budget.charge(24L + 4L * ((CharSequence) value).length());
                return value.toString();
            case BINARY:
            case FIXED:
                if (value instanceof ByteBuffer) {
                    ByteBuffer binary = (ByteBuffer) value;
                    budget.charge(32L + binary.remaining());
                    // Manifest readers reuse writable backing arrays before this batch is serialized.
                    byte[] detached = new byte[binary.remaining()];
                    binary.duplicate().get(detached);
                    return new SerializedBinary(detached);
                }
                byte[] binary = (byte[]) value;
                budget.charge(24L + binary.length);
                return binary.clone();
            default:
                budget.charge(32);
                return value;
        }
    }

    private static final class Budget {
        private long remaining = MAX_ROW_BYTES;

        private void charge(long bytes) {
            if (bytes > remaining) {
                throw new IllegalArgumentException("Iceberg metadata row exceeds the supported byte limit");
            }
            remaining -= bytes;
        }
    }

    private static final class SerializedBinary implements Serializable {
        private static final long serialVersionUID = 1L;
        private final byte[] bytes;

        private SerializedBinary(byte[] bytes) {
            this.bytes = bytes;
        }

        private Object readResolve() {
            // ByteBuffer is not Serializable, but the SDK's row readers require it after transport.
            return ByteBuffer.wrap(bytes);
        }
    }
}
