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

package org.apache.doris.mtmv;

import org.apache.doris.catalog.MTMV;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.mtmv.MTMVRefreshEnum.MTMVState;
import org.apache.doris.persist.AlterMTMV;
import org.apache.doris.persist.EditLog.EditLogItem;

import com.google.common.collect.Sets;
import mockit.Expectations;
import mockit.Mocked;
import org.apache.commons.collections4.CollectionUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.List;
import java.util.Set;

public class MTMVRelationManagerTest {
    @Mocked
    private BaseTableInfo mv1;
    @Mocked
    private BaseTableInfo mv2;
    @Mocked
    private BaseTableInfo t3;
    @Mocked
    private BaseTableInfo t4;

    @Before
    public void setUp() throws NoSuchMethodException, SecurityException, AnalysisException {
        new Expectations() {
            {
                mv1.getCtlName();
                minTimes = 0;
                result = "ctl1";

                mv1.getDbName();
                minTimes = 0;
                result = "db1";

                mv1.getTableName();
                minTimes = 0;
                result = "mv1";

                mv2.getCtlName();
                minTimes = 0;
                result = "ctl1";

                mv2.getDbName();
                minTimes = 0;
                result = "db1";

                mv2.getTableName();
                minTimes = 0;
                result = "mv2";

                t3.getCtlName();
                minTimes = 0;
                result = "ctl1";

                t3.getDbName();
                minTimes = 0;
                result = "db1";

                t3.getTableName();
                minTimes = 0;
                result = "t3";

                t4.getCtlName();
                minTimes = 0;
                result = "ctl1";

                t4.getDbName();
                minTimes = 0;
                result = "db1";

                t4.getTableName();
                minTimes = 0;
                result = "t4";
            }
        };
    }

    @Test
    public void testGetMtmvsByBaseTableOneLevelAndFromView() {
        // mock mv2==>mv1,t3; mv1==>t4
        MTMVRelationManager manager = new MTMVRelationManager();
        MTMVRelation mv2Relation = new MTMVRelation(Sets.newHashSet(mv1, t3, t4), Sets.newHashSet(mv1, t3),
                Sets.newHashSet(mv1, t3),
                Sets.newHashSet(), Sets.newHashSet());
        MTMVRelation mv1Relation = new MTMVRelation(Sets.newHashSet(t4), Sets.newHashSet(t4), Sets.newHashSet(t4),
                Sets.newHashSet(), Sets.newHashSet());
        manager.refreshMTMVCache(mv2Relation, mv2);
        manager.refreshMTMVCache(mv1Relation, mv1);
        // should return mv2
        Set<BaseTableInfo> mv1OneLevel = manager.getMtmvsByBaseTableOneLevelAndFromView(mv1);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv2), mv1OneLevel));
        // should return mv2
        Set<BaseTableInfo> t3OneLevel = manager.getMtmvsByBaseTableOneLevelAndFromView(t3);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv2), t3OneLevel));
        // should return mv1
        Set<BaseTableInfo> t4OneLevel = manager.getMtmvsByBaseTableOneLevelAndFromView(t4);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv1), t4OneLevel));

        // update mv2 only use t3,remove mv1
        mv2Relation = new MTMVRelation(Sets.newHashSet(t3), Sets.newHashSet(t3), Sets.newHashSet(t3),
                Sets.newHashSet(), Sets.newHashSet());
        manager.refreshMTMVCache(mv2Relation, mv2);
        // should return empty
        mv1OneLevel = manager.getMtmvsByBaseTableOneLevelAndFromView(mv1);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(), mv1OneLevel));
        // should return mv2
        t3OneLevel = manager.getMtmvsByBaseTableOneLevelAndFromView(t3);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv2), t3OneLevel));
        // should return mv1
        t4OneLevel = manager.getMtmvsByBaseTableOneLevelAndFromView(t4);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv1), t4OneLevel));
    }

    @Test
    public void testGetMtmvsByBaseTable() {
        // mock mv2==>mv1,t3; mv1==>t4
        MTMVRelationManager manager = new MTMVRelationManager();
        MTMVRelation mv2Relation = new MTMVRelation(Sets.newHashSet(mv1, t3, t4), Sets.newHashSet(mv1, t3),
                Sets.newHashSet(mv1, t3),
                Sets.newHashSet(), Sets.newHashSet());
        MTMVRelation mv1Relation = new MTMVRelation(Sets.newHashSet(t4), Sets.newHashSet(t4), Sets.newHashSet(t4),
                Sets.newHashSet(), Sets.newHashSet());
        manager.refreshMTMVCache(mv2Relation, mv2);
        manager.refreshMTMVCache(mv1Relation, mv1);
        // should return mv2
        Set<BaseTableInfo> mv1All = manager.getMtmvsByBaseTable(mv1);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv2), mv1All));
        // should return mv2
        Set<BaseTableInfo> t3All = manager.getMtmvsByBaseTable(t3);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv2), t3All));
        // should return mv1
        Set<BaseTableInfo> t4All = manager.getMtmvsByBaseTable(t4);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv1, mv2), t4All));

        // update mv2 only use t3,remove mv1
        mv2Relation = new MTMVRelation(Sets.newHashSet(t3), Sets.newHashSet(t3), Sets.newHashSet(t3),
                Sets.newHashSet(), Sets.newHashSet());
        manager.refreshMTMVCache(mv2Relation, mv2);
        // should return empty
        mv1All = manager.getMtmvsByBaseTableOneLevelAndFromView(mv1);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(), mv1All));
        // should return mv2
        t3All = manager.getMtmvsByBaseTableOneLevelAndFromView(t3);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv2), t3All));
        // should return mv1
        t4All = manager.getMtmvsByBaseTableOneLevelAndFromView(t4);
        Assert.assertTrue(CollectionUtils.isEqualCollection(Sets.newHashSet(mv1), t4All));
    }

    @Test
    public void testDropTableInvalidatesDependentMtmv() {
        MTMVRelationManager manager = new MTMVRelationManager();
        manager.refreshMTMVCache(new MTMVRelation(Sets.newHashSet(t3), Sets.newHashSet(t3),
                Sets.newHashSet(t3), Sets.newHashSet(), Sets.newHashSet()), mv1);
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("db1");
        Mockito.when(mtmv.getName()).thenReturn("mv1");
        EditLogItem editLogItem = Mockito.mock(EditLogItem.class);
        Mockito.when(mtmv.alterStatus(Mockito.any(AlterMTMV.class), Mockito.eq(false)))
                .thenReturn(editLogItem);
        try (MockedStatic<MTMVUtil> util = Mockito.mockStatic(MTMVUtil.class)) {
            util.when(() -> MTMVUtil.getTable(mv1)).thenReturn(mtmv);

            manager.dropTable(t3);
        }

        ArgumentCaptor<AlterMTMV> alterCaptor = ArgumentCaptor.forClass(AlterMTMV.class);
        Mockito.verify(mtmv, Mockito.times(1)).alterStatus(alterCaptor.capture(), Mockito.eq(false));
        AlterMTMV alter = alterCaptor.getValue();
        Assert.assertEquals(MTMVAlterOpType.ALTER_STATUS, alter.getOpType());
        Assert.assertEquals(MTMVState.SCHEMA_CHANGE, alter.getStatus().getState());
        Assert.assertTrue(alter.getStatus().getSchemaChangeDetail(),
                alter.getStatus().getSchemaChangeDetail().startsWith("The base table has been deleted:"));
        Mockito.verify(editLogItem, Mockito.times(1)).await();
    }

    @Test
    public void testDropTablesAsyncDeduplicatesDependentMtmv() {
        MTMVRelationManager manager = new MTMVRelationManager();
        manager.refreshMTMVCache(new MTMVRelation(Sets.newHashSet(t3, t4), Sets.newHashSet(t3, t4),
                Sets.newHashSet(t3, t4), Sets.newHashSet(), Sets.newHashSet()), mv2);
        MTMV mtmv = Mockito.mock(MTMV.class);
        Mockito.when(mtmv.getQualifiedDbName()).thenReturn("db1");
        Mockito.when(mtmv.getName()).thenReturn("mv2");
        EditLogItem editLogItem = Mockito.mock(EditLogItem.class);
        Mockito.when(mtmv.alterStatus(Mockito.any(AlterMTMV.class), Mockito.eq(false)))
                .thenReturn(editLogItem);
        List<EditLogItem> edits;
        try (MockedStatic<MTMVUtil> util = Mockito.mockStatic(MTMVUtil.class)) {
            util.when(() -> MTMVUtil.getTable(mv2)).thenReturn(mtmv);

            edits = manager.dropTablesAsync(Arrays.asList(t3, t4));
        }

        Assert.assertEquals(1, edits.size());
        Assert.assertSame(editLogItem, edits.get(0));
        ArgumentCaptor<AlterMTMV> alterCaptor = ArgumentCaptor.forClass(AlterMTMV.class);
        Mockito.verify(mtmv, Mockito.times(1)).alterStatus(alterCaptor.capture(), Mockito.eq(false));
        AlterMTMV alter = alterCaptor.getValue();
        Assert.assertEquals(MTMVAlterOpType.ALTER_STATUS, alter.getOpType());
        Assert.assertEquals(MTMVState.SCHEMA_CHANGE, alter.getStatus().getState());
        Assert.assertTrue(alter.getStatus().getSchemaChangeDetail(),
                alter.getStatus().getSchemaChangeDetail().startsWith("The base table has been deleted:"));
        Mockito.verify(editLogItem, Mockito.never()).await();
    }
}
