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

package org.apache.doris.fluss;

import org.apache.fluss.client.table.Table;
import org.apache.fluss.client.table.scanner.ScanRecord;
import org.apache.fluss.client.table.scanner.log.LogScanner;
import org.apache.fluss.client.table.scanner.log.ScanRecords;
import org.apache.fluss.exception.FetchException;
import org.apache.fluss.metadata.LogFormat;
import org.apache.fluss.metadata.TableBucket;
import org.apache.fluss.row.GenericRow;
import org.apache.fluss.row.InternalRow;
import org.apache.fluss.types.RowType;

import java.io.Closeable;
import java.io.IOException;
import java.time.Duration;
import javax.annotation.Nullable;

/** A single bucket's log scanner, shared by bounded log, PK replay and snapshot-plus-log reads. */
final class FlussLogScanner implements Closeable {
    @Nullable private final Table table;
    private final int[] fields;
    private LogScanner scanner;
    @Nullable private InternalRow.FieldGetter[] getters;
    private boolean retried;

    FlussLogScanner(LogScanner scanner, @Nullable Table table, int[] fields) {
        this.scanner = scanner;
        this.table = table;
        this.fields = fields;
    }

    ScanRecords poll(Duration timeout, TableBucket bucket, long nextOffset) throws IOException {
        try {
            return scanner.poll(timeout);
        } catch (FetchException failure) {
            // Fluss 1.0 only appends columns. An index valid today may exceed the width of an
            // older Arrow batch. Its fetch collector exposes this code only in the message.
            if (retried || table == null || table.getTableInfo().getSchemaId() <= 1
                    || table.getTableInfo().getTableConfig().getLogFormat() != LogFormat.ARROW
                    || failure.getMessage() == null
                    || !failure.getMessage().startsWith("Unexpected error code INVALID_COLUMN_PROJECTION ")) {
                throw failure;
            }
        }

        // Keep pushdown on every range that accepts it. On rejection, let the client resolve the
        // old batch to the target schema. Resume after the last delivered row or control record.
        retried = true;
        close();
        getters = localProjection(table.getTableInfo().getRowType(), fields);
        scanner = table.newScan().createLogScanner();
        if (bucket.getPartitionId() == null) {
            scanner.subscribe(bucket.getBucket(), nextOffset);
        } else {
            scanner.subscribe(bucket.getPartitionId(), bucket.getBucket(), nextOffset);
        }
        return scanner.poll(timeout);
    }

    @Nullable
    private static InternalRow.FieldGetter[] localProjection(RowType type, int[] fields) {
        boolean identity = type.getFieldCount() == fields.length;
        for (int i = 0; identity && i < fields.length; i++) {
            identity = fields[i] == i;
        }
        if (identity) {
            return null;
        }
        InternalRow.FieldGetter[] getters = new InternalRow.FieldGetter[fields.length];
        for (int i = 0; i < fields.length; i++) {
            getters[i] = InternalRow.createFieldGetter(type.getTypeAt(fields[i]), fields[i]);
        }
        return getters;
    }

    InternalRow row(ScanRecord record) {
        InternalRow row = record.getRow();
        if (getters == null) {
            return row;
        }
        // PK replay keeps one row per key across polls. A view would retain all unrequested fields.
        GenericRow projected = new GenericRow(getters.length);
        for (int i = 0; i < getters.length; i++) {
            projected.setField(i, getters[i].getFieldOrNull(row));
        }
        return projected;
    }

    @Override
    public void close() throws IOException {
        LogScanner current = scanner;
        scanner = null;
        if (current != null) {
            try {
                current.close();
            } catch (Exception e) {
                throw new IOException("Failed to close the fluss log scanner", e);
            }
        }
    }
}
