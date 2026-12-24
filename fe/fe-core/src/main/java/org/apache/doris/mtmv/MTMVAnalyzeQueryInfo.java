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

import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.commands.info.ColumnDefinition;

import java.util.List;
import javax.annotation.Nullable;

public class MTMVAnalyzeQueryInfo {
    private MTMVRelation relation;
    private MTMVPartitionInfo mvPartitionInfo;
    private List<ColumnDefinition> columnDefinitions;
    @Nullable
    private Plan analyzedPlan;

    public MTMVAnalyzeQueryInfo(List<ColumnDefinition> columnDefinitions, MTMVPartitionInfo mvPartitionInfo,
            MTMVRelation relation) {
        this(columnDefinitions, mvPartitionInfo, relation, null);
    }

    public MTMVAnalyzeQueryInfo(List<ColumnDefinition> columnDefinitions, MTMVPartitionInfo mvPartitionInfo,
            MTMVRelation relation, @Nullable Plan analyzedPlan) {
        this.columnDefinitions = columnDefinitions;
        this.mvPartitionInfo = mvPartitionInfo;
        this.relation = relation;
        this.analyzedPlan = analyzedPlan;
    }

    public List<ColumnDefinition> getColumnDefinitions() {
        return columnDefinitions;
    }

    public MTMVPartitionInfo getMvPartitionInfo() {
        return mvPartitionInfo;
    }

    public MTMVRelation getRelation() {
        return relation;
    }

    @Nullable
    public Plan getAnalyzedPlan() {
        return analyzedPlan;
    }
}
