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

package org.apache.doris.nereids.util;

import org.apache.doris.catalog.Column;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Utility to determine whether FE can safely request row-store lazy fetch on BE. */
public final class RowStoreFetchChecker {
    private RowStoreFetchChecker() {
    }

    /**
     * Only distinct, visible, whole columns can be fetched from the row store.
     */
    public static boolean canUseRowStoreForLazySlots(List<Slot> lazySlots) {
        Set<Integer> originalColumnUniqueIds = new HashSet<>();
        for (Slot lazySlot : lazySlots) {
            if (!(lazySlot instanceof SlotReference)) {
                return false;
            }
            SlotReference slotReference = (SlotReference) lazySlot;
            // Row-store values are keyed by column UID without sub-column paths. Hidden columns
            // such as __DORIS_VERSION_COL__ may still contain pre-publish placeholders.
            if (slotReference.hasSubColPath() || !slotReference.isVisible()) {
                return false;
            }
            Optional<Column> originalColumn = slotReference.getOriginalColumn();
            if (!originalColumn.isPresent()) {
                return false;
            }
            Column column = originalColumn.get();
            // Row-store JSON is written at flush, before the rowset receives its commit TSO at publish.
            if (column.isCommitTsoColumn() || !originalColumnUniqueIds.add(column.getUniqueId())) {
                return false;
            }
        }
        return true;
    }
}
