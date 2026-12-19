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
// This file is copied from
// https://github.com/apache/impala/blob/branch-2.9.0/fe/src/main/java/org/apache/impala/DescriptorTable.java
// and modified by Doris

package org.apache.doris.analysis;

import org.apache.doris.catalog.JdbcTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.datasource.jdbc.JdbcExternalTable;
import org.apache.doris.thrift.TDescriptorTable;
import org.apache.doris.thrift.TTableDescriptor;
import org.apache.doris.thrift.TTupleDescriptor;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Maps;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Repository for tuple (and slot) descriptors.
 * Descriptors should only be created through this class, which assigns
 * them unique ids..
 */
public class DescriptorTable {
    private final HashMap<TupleId, TupleDescriptor> tupleDescs = new HashMap<TupleId, TupleDescriptor>();
    private final IdGenerator<TupleId> tupleIdGenerator = TupleId.createGenerator();
    private final IdGenerator<SlotId> slotIdGenerator = SlotId.createGenerator();
    private final HashMap<SlotId, SlotDescriptor> slotDescs = Maps.newHashMap();
    private final Map<List<String>, JdbcTable> jdbcScanTables = Maps.newHashMap();
    private TDescriptorTable thriftDescTable = null; // serialized version of this

    public DescriptorTable() {
    }

    public TupleDescriptor createTupleDescriptor() {
        TupleDescriptor d = new TupleDescriptor(tupleIdGenerator.getNextId());
        tupleDescs.put(d.getId(), d);
        return d;
    }

    public TupleDescriptor createTupleDescriptor(String debugName) {
        TupleDescriptor d = new TupleDescriptor(tupleIdGenerator.getNextId(), debugName);
        tupleDescs.put(d.getId(), d);
        return d;
    }

    public SlotDescriptor addSlotDescriptor(TupleDescriptor d) {
        SlotDescriptor result = new SlotDescriptor(slotIdGenerator.getNextId(), d);
        d.addSlot(result);
        slotDescs.put(result.getId(), result);
        return result;
    }

    /**
     * Append copy of src to dest.
     */
    public SlotDescriptor copySlotDescriptor(TupleDescriptor dest, SlotDescriptor src) {
        SlotDescriptor result = new SlotDescriptor(slotIdGenerator.getNextId(), dest, src);
        dest.addSlot(result);
        slotDescs.put(result.getId(), result);
        return result;
    }

    public TupleDescriptor getTupleDesc(TupleId id) {
        return tupleDescs.get(id);
    }

    public JdbcTable bindJdbcScanTable(JdbcExternalTable table) {
        // A table ID can collide when a database or table name contains a dot.
        return jdbcScanTables.computeIfAbsent(jdbcScanTableKey(table), ignored -> table.getJdbcTable());
    }

    public TDescriptorTable toThrift() {
        if (thriftDescTable != null) {
            return thriftDescTable;
        }

        TDescriptorTable result = new TDescriptorTable();
        Map<Long, TableIf> referencedTbls = Maps.newHashMap();
        Map<JdbcTable, List<TTupleDescriptor>> jdbcTuples = new IdentityHashMap<>();
        for (TupleDescriptor tupleD : tupleDescs.values()) {
            TTupleDescriptor tuple = tupleD.toThrift();
            result.addToTupleDescriptors(tuple);
            TableIf table = tupleD.getTable();
            if (table != null && table.getId() >= 0) {
                JdbcTable boundTable = table instanceof JdbcExternalTable
                        ? jdbcScanTables.get(jdbcScanTableKey((JdbcExternalTable) table)) : null;
                if (boundTable != null) {
                    jdbcTuples.computeIfAbsent(boundTable, ignored -> new ArrayList<>()).add(tuple);
                } else {
                    referencedTbls.put(table.getId(), table);
                }
            }
            for (SlotDescriptor slotD : tupleD.getSlots()) {
                result.addToSlotDescriptors(slotD.toThrift());
            }
        }

        for (TableIf tbl : referencedTbls.values()) {
            result.addToTableDescriptors(tbl.toThrift());
        }
        if (!jdbcTuples.isEmpty()) {
            addJdbcScanDescriptors(result, jdbcTuples);
        }
        thriftDescTable = result;
        return result;
    }

    private static void addJdbcScanDescriptors(TDescriptorTable result,
            Map<JdbcTable, List<TTupleDescriptor>> jdbcTuples) {
        // The BE indexes table descriptors by the low 32 bits of their ID.
        Set<Integer> usedTableIds = new HashSet<>();
        if (result.isSetTableDescriptors()) {
            for (TTableDescriptor table : result.getTableDescriptors()) {
                usedTableIds.add((int) table.getId());
            }
        }
        Set<Integer> reservedTableIds = new HashSet<>(usedTableIds);
        for (JdbcTable table : jdbcTuples.keySet()) {
            reservedTableIds.add((int) table.getId());
        }
        int nextId = Integer.MAX_VALUE;
        for (Map.Entry<JdbcTable, List<TTupleDescriptor>> entry : jdbcTuples.entrySet()) {
            // Serialize the connection used to generate the scan SQL, even after a refresh.
            TTableDescriptor table = entry.getKey().toThrift();
            int executionId = (int) table.getId();
            if (!usedTableIds.add(executionId)) {
                while (reservedTableIds.contains(nextId)) {
                    nextId--;
                }
                executionId = nextId--;
                table.setId(executionId);
            }
            for (TTupleDescriptor tuple : entry.getValue()) {
                tuple.setTableId(executionId);
            }
            result.addToTableDescriptors(table);
        }
    }

    private static List<String> jdbcScanTableKey(JdbcExternalTable table) {
        return ImmutableList.of(Long.toString(table.getCatalog().getId()), table.getDbName(), table.getName());
    }

    public String getExplainString() {
        StringBuilder out = new StringBuilder();
        out.append("\nTuples:\n");
        for (TupleDescriptor desc : tupleDescs.values()) {
            out.append(desc.getExplainString()).append("\n");
        }
        return out.toString();
    }
}
