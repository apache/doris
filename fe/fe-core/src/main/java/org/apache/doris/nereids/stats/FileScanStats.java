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

package org.apache.doris.nereids.stats;

import org.apache.doris.analysis.TableScanParams;
import org.apache.doris.analysis.TableSnapshot;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics;
import org.apache.doris.connector.spi.mvcc.ConnectorSnapshotStatistics.ColumnNdv;
import org.apache.doris.datasource.mvcc.MvccUtil;
import org.apache.doris.datasource.mvcc.PluginDrivenMvccSnapshot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalFileScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalFileScan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.analysis.ColStatsMeta;
import org.apache.doris.statistics.analysis.TableStatsMeta;
import org.apache.doris.statistics.model.ColumnStatistic;
import org.apache.doris.statistics.model.ColumnStatisticBuilder;
import org.apache.doris.statistics.util.StatisticsUtil;

import java.util.Optional;

/** Select one population for both join reordering and scan estimation. */
record FileScanStats(long rowCount, boolean useColumnCache, ConnectorSnapshotStatistics snapshot,
        TableStatsMeta meta, String tableName) {
    private static FileScanStats tableStats(TableIf table, boolean useColumnCache) {
        return new FileScanStats(table.getRowCount(), useColumnCache, ConnectorSnapshotStatistics.EMPTY, null, null);
    }

    static FileScanStats resolve(CatalogRelation relation) {
        ConnectContext context = ConnectContext.get();
        boolean enabled = context != null && context.getSessionVariable().enableStats
                && !context.getState().isPlanWithUnKnownColumnStats() && !context.getState().isInternal();
        TableIf table = relation.getTable();
        if (enabled && relation instanceof LogicalFileScan scan) {
            return resolve(table, scan.getTableSnapshot(), scan.getScanParams());
        }
        if (enabled && relation instanceof PhysicalFileScan scan) {
            return resolve(table, scan.getTableSnapshot(), scan.getScanParams());
        }
        return tableStats(table, enabled);
    }

    private static FileScanStats resolve(TableIf table, Optional<TableSnapshot> version,
            Optional<TableScanParams> params) {
        ConnectorSnapshotStatistics stats = MvccUtil.getSnapshotFromContext(table, version, params)
                .filter(PluginDrivenMvccSnapshot.class::isInstance)
                .map(value -> ((PluginDrivenMvccSnapshot) value).getConnectorSnapshot().getStatistics())
                .orElse(ConnectorSnapshotStatistics.EMPTY);
        if (stats.columnNdvs().isEmpty()) {
            return tableStats(table, true);
        }
        if (version.isPresent() || params.isPresent()) {
            // getRowCount() can fall through to the latest snapshot on equality deletes. Neither
            // that count nor any latest column belongs to this selector, even in a self-join.
            return new FileScanStats(stats.rowCount(), false, stats, null, null);
        }
        TableStatsMeta meta = Env.getCurrentEnv().getAnalysisManager().findTableStatsStatus(table.getId());
        if (stats.rowCount() <= 0 || (meta != null && meta.userInjected)) {
            return tableStats(table, true);
        }
        return new FileScanStats(stats.rowCount(), true, stats, meta, table.getName());
    }

    ColumnStatistic column(SlotReference slot, ColumnStatistic cached, double rows) {
        ColumnStatisticBuilder column = new ColumnStatisticBuilder(cached, rows);
        // A fallback population (including the one-row planner minimum) cannot size this sketch.
        if (rowCount <= 0 || snapshot.columnNdvs().isEmpty()) {
            return column.build();
        }
        // A later ANALYZE can finish while the statement still holds a smaller population.
        // This also affects columns with no sketch of their own.
        if (!cached.isUnKnown && (cached.count > rows || cached.numNulls > rows)) {
            cached = ColumnStatistic.UNKNOWN;
            column = new ColumnStatisticBuilder(cached, rows);
        }
        Column source = slot.getOriginalColumn().orElse(null);
        if (source == null || StatisticsUtil.isUnsupportedType(source.getType())) {
            return column.build();
        }
        ColumnNdv estimate = snapshot.columnNdvs().get(source.getUniqueId());
        if (estimate == null) {
            return column.build();
        }
        if (!cached.isUnKnown) {
            ColStatsMeta analyzed = meta == null ? null : meta.findColumnStatsMeta(tableName, slot.getName());
            ColStatsMeta.CollectionTime collected = analyzed == null ? null
                    : analyzed.collectionBefore(cached.updatedTime, estimate.sourceTimestampMillis());
            if (collected == null) {
                return column.build();
            }
            // ANALYZE is keyed by name. A rename can give an unrelated field the same name.
            if (!collected.matchesField(source.getUniqueId())) {
                cached = ColumnStatistic.UNKNOWN;
            }
        }
        if (cached.isUnKnown) {
            column = new ColumnStatisticBuilder(rows);
            column.normalizeAvgSizeByte(slot.getDataType());
            if (slot.nullable()) {
                column.setNullCountUnknown();
            }
        } else if (cached.count != rows && slot.nullable()) {
            // Only replacing this column's estimate can invalidate its measured null count.
            column.setNullCountUnknown();
        }
        // Old hot keys can outnumber the new NDV. Rebuild the original without stale frequencies.
        return column.setHotValues(null).setNdv(Math.min(estimate.ndv(), rows)).setOriginal(null).build();
    }
}
