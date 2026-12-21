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

package org.apache.doris.nereids.glue.translator;

import org.apache.doris.analysis.DescriptorTable;
import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotRef;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Type;
import org.apache.doris.datasource.scan.PluginDrivenScanNode;
import org.apache.doris.nereids.trees.expressions.GreaterThan;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.literal.BigIntLiteral;
import org.apache.doris.nereids.trees.plans.physical.PhysicalTVFRelation;
import org.apache.doris.nereids.types.BigIntType;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.List;

public class PhysicalPlanTranslatorVectorSearchTest {
    @Test
    public void planPrefilterUsesTheRelationsOwnSlotMapping() {
        SlotReference id = new SlotReference("id", BigIntType.INSTANCE);
        PhysicalTVFRelation relation = Mockito.mock(PhysicalTVFRelation.class);
        Mockito.when(relation.getSearchPrefilter()).thenReturn(
                Collections.singletonList(new GreaterThan(id, new BigIntLiteral(1))));
        DescriptorTable descriptors = new DescriptorTable();
        descriptors.addSlotDescriptor(descriptors.createTupleDescriptor());
        TupleDescriptor tuple = descriptors.createTupleDescriptor();
        SlotDescriptor descriptor = descriptors.addSlotDescriptor(tuple);
        descriptor.setColumn(new Column("id", Type.BIGINT));
        descriptor.setType(Type.BIGINT);
        PlanTranslatorContext context = new PlanTranslatorContext();
        context.addExprIdSlotRefPair(id.getExprId(), new SlotRef(descriptor));
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class);
        PhysicalPlanTranslator.populateSearchPrefilter(relation, node, context);
        ArgumentCaptor<List<Expr>> predicates = ArgumentCaptor.forClass(List.class);
        Mockito.verify(node).setVectorPrefilter(predicates.capture());
        Assertions.assertEquals(1, predicates.getValue().size());
        Assertions.assertEquals(descriptor.getId(),
                ((SlotRef) predicates.getValue().get(0).getChild(0)).getSlotId());
    }

    @Test
    public void ordinaryTvfHasNoCandidatePrefilter() {
        PhysicalTVFRelation relation = Mockito.mock(PhysicalTVFRelation.class);
        Mockito.when(relation.getSearchPrefilter()).thenReturn(Collections.emptyList());
        PluginDrivenScanNode node = Mockito.mock(PluginDrivenScanNode.class);
        PhysicalPlanTranslator.populateSearchPrefilter(relation, node, new PlanTranslatorContext());
        Mockito.verifyNoInteractions(node);
    }
}
