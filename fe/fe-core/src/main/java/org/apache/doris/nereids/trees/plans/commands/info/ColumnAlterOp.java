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
import org.apache.doris.analysis.ColumnPath;

import java.util.List;
import java.util.Map;

/** Common inputs for ALTER TABLE clauses that change columns. */
public abstract class ColumnAlterOp extends AlterTableOp {
    protected final ColumnPath columnPath;
    protected final String rollupName;
    private final Map<String, String> properties;

    protected ColumnAlterOp(AlterOpType opType, ColumnPath columnPath, String rollupName,
            Map<String, String> properties) {
        super(opType);
        this.columnPath = columnPath;
        this.rollupName = rollupName;
        this.properties = properties;
    }

    /** Bulk ADD and REORDER have no single target path. */
    public ColumnPath getColumnPath() {
        return columnPath;
    }

    public String getRollupName() {
        return rollupName;
    }

    @Override
    public Map<String, String> getProperties() {
        return properties;
    }

    /** Definitions supplied by ADD and MODIFY, before individual clause validation. */
    public List<ColumnDefinition> getColumnDefinitions() {
        return List.of();
    }
}
