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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.alter.AlterOpType;
import org.apache.doris.analysis.InvertedIndexUtil;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.info.IndexType;
import org.apache.doris.catalog.info.TableNameInfo;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.mtmv.MTMVRefreshEnum.BuildMode;
import org.apache.doris.qe.ConnectContext;

import com.google.common.collect.Maps;

import java.util.Map;
import java.util.Optional;

/**
 * CreateIndexOp
 */
public class CreateIndexOp extends AlterTableOp {
    // index definition class
    private IndexDefinition indexDef;
    // when alter = true, clause like: alter table add index xxxx
    // when alter = false, clause like: create index xx on table xxxx
    private boolean alter;
    // index internal class
    private Index index;
    // BUILD IMMEDIATE or BUILD DEFERRED of the statement; null when the statement has no BUILD clause.
    private final BuildMode buildMode;

    public CreateIndexOp(TableNameInfo tableName, IndexDefinition indexDefinition, boolean alter) {
        this(tableName, indexDefinition, alter, null);
    }

    public CreateIndexOp(TableNameInfo tableName, IndexDefinition indexDefinition, boolean alter,
            BuildMode buildMode) {
        super(AlterOpType.SCHEMA_CHANGE);
        this.tableName = tableName;
        this.indexDef = indexDefinition;
        this.alter = alter;
        this.buildMode = buildMode;
    }

    @Override
    public Map<String, String> getProperties() {
        return Maps.newHashMap();
    }

    public Index getIndex() {
        return index;
    }

    public IndexDefinition getIndexDef() {
        return indexDef;
    }

    public boolean isAlter() {
        return alter;
    }

    public TableNameInfo getTableName() {
        return tableName;
    }

    public Optional<BuildMode> getBuildMode() {
        return Optional.ofNullable(buildMode);
    }

    @Override
    public void validate(ConnectContext ctx) throws UserException {
        if (indexDef == null) {
            throw new AnalysisException("index definition expected.");
        }
        if (tableName != null) {
            tableName.analyze(ctx.getNameSpaceContext());
        }

        indexDef.validate();
        if (indexDef.getIndexType() == IndexType.INVERTED) {
            // Resolve names before duplicate checks and before the catalog index copies the properties.
            InvertedIndexUtil.resolvePolicyNames(indexDef.getProperties());
        }
        index = indexDef.translateToCatalogStyle();
    }

    @Override
    public boolean allowOpMTMV() {
        return true;
    }

    @Override
    public boolean needChangeMTMVState() {
        return false;
    }

    @Override
    public boolean allowOnChangelogTable() {
        // Adding secondary index is allowed for changelog tables.
        return true;
    }

    @Override
    public String toSql() {
        String sql = alter ? indexDef.toSql()
                : "CREATE " + indexDef.toSql(tableName != null ? tableName.toSql() : null);
        return buildMode == null ? sql : sql + " BUILD " + buildMode.name();
    }
}
