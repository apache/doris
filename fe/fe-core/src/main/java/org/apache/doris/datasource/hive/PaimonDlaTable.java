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

package org.apache.doris.datasource.hive;

import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.PartitionType;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.mvcc.MvccSnapshot;
import org.apache.doris.datasource.paimon.PaimonExternalTable;
import org.apache.doris.mtmv.MTMVRefreshContext;
import org.apache.doris.mtmv.MTMVSnapshotIf;

import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

class PaimonDlaTable extends HMSDlaTable {
    private final PaimonExternalTable readTable;

    PaimonDlaTable(HMSExternalTable table) {
        super(table);
        readTable = new PaimonExternalTable(table);
    }

    @Override
    PaimonExternalTable getReadTable() {
        return readTable;
    }

    static boolean matches(Table table) {
        StorageDescriptor sd = table.getSd();
        // Match the format pair used by the Paimon HiveCatalog, including tables without table_type.
        return sd != null && !table.isSetViewOriginalText() && !table.isSetViewExpandedText()
                && "org.apache.paimon.hive.mapred.PaimonInputFormat".equals(sd.getInputFormat())
                && "org.apache.paimon.hive.mapred.PaimonOutputFormat".equals(sd.getOutputFormat());
    }

    @Override
    Map<String, PartitionItem> getAndCopyPartitionItems(Optional<MvccSnapshot> snapshot)
            throws AnalysisException {
        return readTable.getAndCopyPartitionItems(snapshot);
    }

    @Override
    PartitionType getPartitionType(Optional<MvccSnapshot> snapshot) {
        return readTable.getPartitionType(snapshot);
    }

    @Override
    Set<String> getPartitionColumnNames(Optional<MvccSnapshot> snapshot) {
        return readTable.getPartitionColumnNames(snapshot);
    }

    @Override
    List<Column> getPartitionColumns(Optional<MvccSnapshot> snapshot) {
        return readTable.getPartitionColumns(snapshot);
    }

    @Override
    MTMVSnapshotIf getPartitionSnapshot(String partitionName, MTMVRefreshContext context,
            Optional<MvccSnapshot> snapshot) throws AnalysisException {
        return readTable.getPartitionSnapshot(partitionName, context, snapshot);
    }

    @Override
    MTMVSnapshotIf getTableSnapshot(MTMVRefreshContext context, Optional<MvccSnapshot> snapshot)
            throws AnalysisException {
        return readTable.getTableSnapshot(context, snapshot);
    }

    @Override
    MTMVSnapshotIf getTableSnapshot(Optional<MvccSnapshot> snapshot) throws AnalysisException {
        return readTable.getTableSnapshot(snapshot);
    }

    @Override
    boolean isPartitionColumnAllowNull() {
        return readTable.isPartitionColumnAllowNull();
    }
}
