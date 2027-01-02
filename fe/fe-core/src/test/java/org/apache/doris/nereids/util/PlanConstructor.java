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

import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.HashDistributionInfo;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.PartitionInfo;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.ScalarType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.IdGenerator;
import org.apache.doris.nereids.trees.plans.RelationId;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.thrift.TStorageType;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Optional;

public class PlanConstructor {

    public static final OlapTable student;
    public static final OlapTable score;
    public static final OlapTable course;
    public static final OlapTable salary;
    public static final OlapTable event;

    private static final IdGenerator<RelationId> RELATION_ID_GENERATOR = RelationId.createGenerator();

    static {
        student = new OlapTable(0L, "student",
                ImmutableList.of(new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column("gender", Type.INT, false, AggregateType.NONE, "0", ""),
                        new Column("name", Type.STRING, true, AggregateType.NONE, "", ""),
                        new Column("age", Type.INT, true, AggregateType.NONE, "", "")),
                KeysType.PRIMARY_KEYS, new PartitionInfo(), null);
        score = new OlapTable(1L, "score",
                ImmutableList.of(new Column("sid", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column("cid", Type.INT, true, AggregateType.NONE, "", ""),
                        new Column("grade", Type.DOUBLE, true, AggregateType.NONE, "", "")),
                KeysType.PRIMARY_KEYS, new PartitionInfo(), null);
        course = new OlapTable(2L, "course",
                ImmutableList.of(new Column("cid", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column("name", Type.STRING, true, AggregateType.NONE, "", ""),
                        new Column("teacher", Type.STRING, true, AggregateType.NONE, "", "")),
                KeysType.PRIMARY_KEYS, new PartitionInfo(), null);
        salary = new OlapTable(3L, "salary",
                ImmutableList.of(
                        new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column("name", Type.STRING, true, AggregateType.NONE, "", ""),
                        new Column("salary",
                                ScalarType.createDecimalType(PrimitiveType.DECIMAL128,
                                        ScalarType.MAX_DECIMAL128_PRECISION, 2),
                                false, AggregateType.NONE, "", ""),
                        new Column("age", Type.BIGINT, false, AggregateType.NONE, "", "")),
                KeysType.PRIMARY_KEYS, new PartitionInfo(), null);
        event = new OlapTable(4L, "event",
                ImmutableList.of(new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column("grp", Type.INT, true, AggregateType.NONE, "0", ""),
                        new Column("event_date", Type.DATEV2, true, AggregateType.NONE, "0", ""),
                        new Column("event_ts", Type.DATETIMEV2, true, AggregateType.NONE, "0", ""),
                        new Column("val", Type.INT, true, AggregateType.NONE, "", "")),
                KeysType.PRIMARY_KEYS, new PartitionInfo(), null);

        student.setIndexMeta(-1,
                "student",
                student.getFullSchema(),
                0, 0, (short) 0,
                TStorageType.COLUMN,
                KeysType.PRIMARY_KEYS);
        score.setIndexMeta(-1,
                "score",
                score.getFullSchema(),
                0, 0, (short) 0,
                TStorageType.COLUMN,
                KeysType.PRIMARY_KEYS);
        course.setIndexMeta(-1,
                "course",
                course.getFullSchema(),
                0, 0, (short) 0,
                TStorageType.COLUMN,
                KeysType.PRIMARY_KEYS);
        salary.setIndexMeta(-1,
                "salary",
                salary.getFullSchema(),
                0, 0, (short) 0,
                TStorageType.COLUMN,
                KeysType.PRIMARY_KEYS);
        event.setIndexMeta(-1,
                "event",
                event.getFullSchema(),
                0, 0, (short) 0,
                TStorageType.COLUMN,
                KeysType.PRIMARY_KEYS);
    }

    public static OlapTable newOlapTable(long tableId, String tableName, int hashColumn) {
        return newOlapTable(tableId, tableName, hashColumn, KeysType.DUP_KEYS);
    }

    public static OlapTable newOlapTable(long tableId, String tableName, int hashColumn, KeysType keysType) {
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("name", Type.STRING, true, AggregateType.NONE, "", ""));

        HashDistributionInfo hashDistributionInfo = new HashDistributionInfo(3,
                ImmutableList.of(columns.get(hashColumn)));

        OlapTable table = new OlapTable(tableId, tableName, columns,
                keysType, new PartitionInfo(), hashDistributionInfo);
        table.setIndexMeta(-1,
                tableName,
                table.getFullSchema(),
                0, 0, (short) 0,
                TStorageType.COLUMN,
                keysType);
        return table;
    }

    public static OlapTable newDpHyperOlapTable(long tableId, String tableName, int hashColumn) {
        // Use two INT columns to increase chance of join matches in randomized tests
        List<Column> columns = ImmutableList.of(
                new Column("id", Type.INT, true, AggregateType.NONE, "0", ""),
                new Column("age", Type.INT, true, AggregateType.NONE, "0", ""));

        HashDistributionInfo hashDistributionInfo = new HashDistributionInfo(3,
                ImmutableList.of(columns.get(hashColumn)));

        OlapTable table = new OlapTable(tableId, tableName, columns,
                KeysType.DUP_KEYS, new PartitionInfo(), hashDistributionInfo);
        table.setIndexMeta(-1,
                tableName,
                table.getFullSchema(),
                0, 0, (short) 0,
                TStorageType.COLUMN,
                KeysType.DUP_KEYS);
        return table;
    }

    // With OlapTable.
    // Warning: equals() of Table depends on tableId.
    public static LogicalOlapScan newLogicalOlapScan(long tableId, String tableName, int hashColumn) {
        return new LogicalOlapScan(RELATION_ID_GENERATOR.getNextId(), newOlapTable(tableId, tableName, hashColumn),
                ImmutableList.of("db"));
    }

    public static LogicalOlapScan newDpHyperLogicalOlapScan(long tableId, String tableName, int hashColumn) {
        return new LogicalOlapScan(RELATION_ID_GENERATOR.getNextId(),
                newDpHyperOlapTable(tableId, tableName, hashColumn), ImmutableList.of("db"));
    }

    public static LogicalOlapScan newLogicalOlapScanWithSameId(long tableId, String tableName,
            int hashColumn, List<Long> selectedPartitions) {
        return new LogicalOlapScan(RelationId.createGenerator().getNextId(),
                newOlapTable(tableId, tableName, hashColumn), ImmutableList.of("db"),
                selectedPartitions, ImmutableList.of(), Optional.empty(), ImmutableList.of());
    }

    public static RelationId getNextRelationId() {
        return RELATION_ID_GENERATOR.getNextId();
    }
}
