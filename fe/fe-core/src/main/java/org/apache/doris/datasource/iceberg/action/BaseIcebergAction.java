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

package org.apache.doris.datasource.iceberg.action;

import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.UserException;
import org.apache.doris.datasource.iceberg.IcebergExternalMetaCache.WritableTableLease;
import org.apache.doris.datasource.iceberg.IcebergExternalTable;
import org.apache.doris.datasource.iceberg.IcebergMetadataOps;
import org.apache.doris.datasource.iceberg.IcebergUtils;
import org.apache.doris.info.PartitionNamesInfo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.plans.commands.execute.BaseExecuteAction;

import org.apache.iceberg.Table;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Abstract base class for Iceberg-specific EXECUTE TABLE actions.
 * This class extends BaseExecuteAction and provides Iceberg-specific
 * functionality while inheriting common execution action behavior.
 */
public abstract class BaseIcebergAction extends BaseExecuteAction {
    private final IcebergMetadataOps metadataOps;

    protected BaseIcebergAction(String actionType, Map<String, String> properties,
            Optional<PartitionNamesInfo> partitionNamesInfo,
            Optional<Expression> whereCondition, IcebergMetadataOps metadataOps) {
        super(actionType, properties, partitionNamesInfo, whereCondition);
        this.metadataOps = Objects.requireNonNull(metadataOps, "metadataOps is null");
    }

    @Override
    public final boolean isSupported(TableIf table) {
        return table instanceof IcebergExternalTable;
    }

    @Override
    protected final void registerArguments() {
        registerIcebergArguments();
    }

    @Override
    protected final void validateAction() throws UserException {
        validateIcebergAction();
    }

    /**
     * Iceberg-specific argument registration.
     * Subclasses should override this method to register their specific
     * arguments.
     */
    protected abstract void registerIcebergArguments();

    /**
     * Iceberg-specific validation logic.
     * Subclasses should override this method to implement their specific
     * validation.
     */
    protected void validateIcebergAction() throws UserException {
        // Default implementation does nothing.
    }

    @Override
    protected final List<List<String>> executeAction(TableIf table) throws UserException {
        // Keep the pre-mutation generation fence outside the execution catch. The command may
        // safely rebuild the action when acquisition detects a reset, but it must never retry an
        // exception raised after the action body has started.
        WritableTableLease writableLease = IcebergUtils.acquireWritableIcebergTable(
                (IcebergExternalTable) table, metadataOps);
        try (WritableTableLease lease = writableLease) {
            return lease.getAuthenticator().execute(
                    () -> executeIcebergAction(table, lease));
        } catch (UserException e) {
            throw e;
        } catch (Exception e) {
            throw new UserException("Failed to execute Iceberg action: " + e.getMessage(), e);
        }
    }

    /** Override when an action needs to pass the exact writable generation into nested work. */
    protected List<List<String>> executeIcebergAction(TableIf table, WritableTableLease lease)
            throws UserException {
        return executeIcebergAction(table, lease.getTable());
    }

    /** Execute an action while the writable table's exact catalog generation remains retained. */
    protected List<List<String>> executeIcebergAction(TableIf table, Table icebergTable)
            throws UserException {
        throw new UnsupportedOperationException("Iceberg action must implement an execution hook");
    }

}
