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

package org.apache.doris.connector.paimon;

import com.google.common.base.Suppliers;
import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.mergetree.SortedRun;
import org.apache.paimon.mergetree.compact.IntervalPartition;
import org.apache.paimon.table.FileStoreTable;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.function.Supplier;

/** Match the key ranges Paimon can reduce together within one snapshot split. */
final class PaimonMergeSections {
    private final Supplier<Comparator<InternalRow>> comparator;
    private final FileStoreTable table;

    PaimonMergeSections(FileStoreTable table) {
        this.table = table;
        comparator = Suppliers.memoize(
                () -> table.store() instanceof KeyValueFileStore store ? store.newKeyComparator() : null);
    }

    List<List<DataFileMeta>> reductions(List<DataFileMeta> files) {
        // Lookup can reduce even a lone version. Without a physical comparator we cannot
        // prove that keys are disjoint, so retain all checks in that case too.
        int keys = table.schema().trimmedPrimaryKeys().size();
        if (table.coreOptions().needLookup() || comparator.get() == null || keys == 0
                || files.stream().anyMatch(file -> file.minKey() == null || file.maxKey() == null
                        || file.minKey().getFieldCount() != keys || file.maxKey().getFieldCount() != keys)) {
            return List.of(files);
        }
        List<List<DataFileMeta>> groups = new ArrayList<>();
        for (List<SortedRun> section : new IntervalPartition(files, comparator.get()).partition()) {
            // Older writers may repeat a key inside a file. Only a lone one-row
            // file is guaranteed to bypass both readers' reducers.
            List<DataFileMeta> group = section.stream().flatMap(run -> run.files().stream()).toList();
            if (group.size() != 1 || group.get(0).rowCount() != 1) {
                groups.add(group);
            }
        }
        return groups;
    }
}
