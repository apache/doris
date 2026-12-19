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

package org.apache.doris.cdcclient.source.reader.mysql.debezium;

import org.apache.doris.cdcclient.source.reader.mysql.debezium.MySqlParallelEventProcessor.ConvertedRow;

import java.io.Serializable;

import io.debezium.connector.mysql.MySqlChangeRecordEmitter;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.data.Envelope.Operation;
import io.debezium.relational.TableSchema;
import io.debezium.schema.DataCollectionSchema;
import io.debezium.util.Clock;

/** Reuses the worker's structs while preserving the original envelope and primary-key handling. */
public final class MySqlConvertedRowEmitter extends MySqlChangeRecordEmitter {
    private final ConvertedRow row;

    public MySqlConvertedRowEmitter(
            MySqlPartition partition,
            MySqlOffsetContext offset,
            Clock clock,
            Operation operation,
            Serializable[] before,
            Serializable[] after,
            ConvertedRow row) {
        super(partition, offset, clock, operation, before, after);
        this.row = row;
    }

    @Override
    public void emitChangeRecords(DataCollectionSchema schema, Receiver<MySqlPartition> receiver)
            throws InterruptedException {
        // Raise conversion failures inside the dispatcher's existing row error policy.
        if (row.error() != null) {
            throw row.error();
        }
        TableSchema table = (TableSchema) schema;
        Object[] before = getOldColumnValues();
        super.emitChangeRecords(
                new TableSchema(
                        table.id(),
                        table.keySchema(),
                        data -> data == before ? row.oldKey() : row.newKey(),
                        table.getEnvelopeSchema(),
                        table.valueSchema(),
                        data -> data == before ? row.oldValue() : row.newValue()),
                receiver);
    }
}
