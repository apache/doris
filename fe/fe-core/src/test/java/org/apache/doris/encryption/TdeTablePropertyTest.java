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

package org.apache.doris.encryption;

import org.apache.doris.analysis.PartitionKeyDesc;
import org.apache.doris.analysis.PartitionValue;
import org.apache.doris.analysis.SinglePartitionDesc;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.ExceptionChecker;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.commands.info.LessThanPartition;
import org.apache.doris.nereids.trees.plans.commands.info.ModifyTablePropertiesOp;
import org.apache.doris.nereids.trees.plans.commands.info.PartitionDefinition;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * The table property tde_algorithm can only be set when the table is created: ALTER TABLE SET rejects it
 * and it cannot be specified for a partition, partitions always inherit the algorithm of the table.
 */
public class TdeTablePropertyTest {

    @Test
    public void testAlterTableSetIsRejected() {
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "SM4");
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "can only be set when creating the table and cannot be modified afterwards",
                () -> new ModifyTablePropertiesOp(properties).validate(null));
    }

    @Test
    public void testPartitionLevelPropertyIsRejected() throws Exception {
        Map<String, String> partitionProperties = Maps.newHashMap();
        partitionProperties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "SM4");
        PartitionKeyDesc keyDesc = PartitionKeyDesc.createLessThan(Lists.newArrayList(new PartitionValue("10")));
        SinglePartitionDesc desc = new SinglePartitionDesc(false, "p1", keyDesc, partitionProperties);
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class, "cannot be specified for a partition",
                () -> desc.analyze(1, null));

        // the properties inherited from the table are not the partition's own, they must not be rejected
        Map<String, String> tableProperties = Maps.newHashMap();
        tableProperties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "SM4");
        SinglePartitionDesc inherited = new SinglePartitionDesc(false, "p1", keyDesc, Maps.newHashMap());
        ExceptionChecker.expectThrowsNoException(() -> inherited.analyze(1, tableProperties));
    }

    @Test
    public void testInheritedPropertyIsNotRejectedAfterTranslation() throws Exception {
        // CREATE MTMV analyzes the partitions with the table properties, then translates them to
        // PartitionDefinition and validates them again, the inherited algorithm must not be taken as the
        // partition's own
        Map<String, String> tableProperties = Maps.newHashMap();
        tableProperties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "AES256");
        PartitionKeyDesc keyDesc = PartitionKeyDesc.createLessThan(Lists.newArrayList(new PartitionValue("10")));
        SinglePartitionDesc desc = new SinglePartitionDesc(true, "p1", keyDesc, Maps.newHashMap());
        desc.analyze(1, tableProperties);
        PartitionDefinition partition = desc.translateToPartitionDefinition();
        ExceptionChecker.expectThrowsNoException(() -> partition.validate(tableProperties));
    }

    @Test
    public void testPartitionLevelPropertyIsRejectedInCreateTable() {
        // CREATE TABLE validates the partitions by PartitionDefinition, the SinglePartitionDesc it is translated
        // to is already analyzed, so the partition's own properties must be checked here
        Map<String, String> tableProperties = Maps.newHashMap();
        LessThanPartition partition = new LessThanPartition(false, "p1", Lists.newArrayList(new IntegerLiteral(10)));
        Map<String, String> partitionProperties = Maps.newHashMap();
        partitionProperties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "SM4");
        partition.setProperties(partitionProperties);
        ExceptionChecker.expectThrowsWithMsg(org.apache.doris.nereids.exceptions.AnalysisException.class,
                "cannot be specified for a partition", () -> partition.validate(tableProperties));

        // the table property is merged into the partition properties, it must not be rejected
        tableProperties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "SM4");
        LessThanPartition inherited = new LessThanPartition(false, "p1", Lists.newArrayList(new IntegerLiteral(10)));
        ExceptionChecker.expectThrowsNoException(() -> inherited.validate(tableProperties));
    }
}
