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

package org.apache.doris.datasource.doris;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Partition;
import org.apache.doris.catalog.PartitionItem;
import org.apache.doris.catalog.Tablet;
import org.apache.doris.catalog.TempPartitions;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.trees.plans.algebra.CatalogRelation;
import org.apache.doris.system.Backend;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Maps;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class RemoteOlapTable extends OlapTable {
    private static final Logger LOG = LogManager.getLogger(RemoteOlapTable.class);

    public static final String CHANGELOG_WRITE_ERROR = "Writing to a changelog-enabled table through a Doris catalog"
            + " is not supported";
    private static final AtomicLong PARTITION_TOPOLOGY_VERSION_GENERATOR = new AtomicLong(0L);

    private RemoteDorisExternalCatalog catalog;
    private RemoteDorisExternalDatabase database;
    // Preserve the remote cluster's table ID before RemoteDorisExternalTable overwrites `id`
    // with the local external table ID, so remote table recreations invalidate cached partition ranges.
    private long remoteTableId = -1L;
    // Monotonic O(1) topology generation stamped by RemoteDorisExternalTable when refreshing metadata.
    private long remoteTopologyVersion = -1L;

    /** Allocate a globally unique formal-partition topology generation for remote snapshots. */
    public static long nextPartitionTopologyVersion() {
        return PARTITION_TOPOLOGY_VERSION_GENERATOR.incrementAndGet();
    }

    public void setRemoteTopologyVersion(long remoteTopologyVersion) {
        this.remoteTopologyVersion = remoteTopologyVersion;
    }

    public RemoteDorisExternalCatalog getCatalog() {
        return catalog;
    }

    public void setCatalog(RemoteDorisExternalCatalog catalog) {
        this.catalog = catalog;
    }

    @Override
    public RemoteDorisExternalDatabase getDatabase() {
        return database;
    }

    public void setDatabase(RemoteDorisExternalDatabase database) {
        this.database = database;
    }

    public static RemoteOlapTable fromOlapTable(OlapTable olapTable) {
        try {
            RemoteOlapTable externalOlapTable = new RemoteOlapTable();
            Class<?> currentClass = olapTable.getClass();
            while (currentClass != null) {
                for (Field field : currentClass.getDeclaredFields()) {
                    if (Modifier.isStatic(field.getModifiers())) {
                        continue;
                    }
                    field.setAccessible(true);
                    field.set(externalOlapTable, field.get(olapTable));
                }
                currentClass = currentClass.getSuperclass();
            }
            externalOlapTable.remoteTableId = olapTable.getId();
            return externalOlapTable;
        } catch (Exception e) {
            throw new RuntimeException("failed to initial external olap table", e);
        }
    }

    public void rebuildPartitions(List<Partition> oldPartitions, List<Partition> updatedPartitions,
            List<Long> removedPartitions)
            throws AnalysisException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("rebuildPartitions oldPartitions: " + oldPartitions.size() + ", updatedPartitions: "
                    + updatedPartitions.size() + ", removedPartitions: " + removedPartitions.size());
        }
        ConcurrentHashMap<Long, Partition> newIdToPartition = new ConcurrentHashMap<>();
        for (Partition oldPartition : oldPartitions) {
            newIdToPartition.put(oldPartition.getId(), oldPartition);
        }
        for (Long removedPartition : removedPartitions) {
            newIdToPartition.remove(removedPartition);
        }
        for (Partition updatedPartition : updatedPartitions) {
            newIdToPartition.put(updatedPartition.getId(), updatedPartition);
        }
        Map<String, Partition> newNameToPartition = Maps.newTreeMap();
        for (Partition partition : newIdToPartition.values()) {
            newNameToPartition.put(partition.getName(), partition);
        }
        this.idToPartition = newIdToPartition;
        this.nameToPartition = newNameToPartition;
    }

    public void rebuildTempPartitions(List<Partition> oldPartitions, List<Partition> updatedPartitions,
                                  List<Long> removedPartitions) {
        if (LOG.isDebugEnabled()) {
            LOG.debug("rebuildTempPartitions oldPartitions: " + oldPartitions.size() + ", updatedPartitions: "
                    + updatedPartitions.size() + ", removedPartitions: " + removedPartitions.size());
        }
        ConcurrentHashMap<Long, Partition> newIdToPartition = new ConcurrentHashMap<>();
        for (Partition oldPartition : oldPartitions) {
            newIdToPartition.put(oldPartition.getId(), oldPartition);
        }
        for (Long removedPartition : removedPartitions) {
            newIdToPartition.remove(removedPartition);
        }
        for (Partition updatedPartition : updatedPartitions) {
            newIdToPartition.put(updatedPartition.getId(), updatedPartition);
        }
        Map<String, Partition> newNameToPartition = Maps.newTreeMap();
        for (Partition partition : newIdToPartition.values()) {
            newNameToPartition.put(partition.getName(), partition);
        }
        this.setTempPartitions(new TempPartitions(newIdToPartition, newNameToPartition));
    }

    public void invalidateBackendsIfNeed() {
        ImmutableMap<Long, Backend> backends =
                Env.getCurrentEnv().getExtMetaCacheMgr()
                        .doris(catalog.getId())
                        .getBackends(catalog.getId());
        for (Partition partition : getPartitions()) {
            for (Tablet tablet : partition.getBaseIndex().getTablets()) {
                for (long backendId : tablet.getBackendIds()) {
                    if (!backends.containsKey(backendId)) {
                        Env.getCurrentEnv().getExtMetaCacheMgr()
                                .doris(catalog.getId())
                                .invalidateBackendCache(catalog.getId());
                        return;
                    }
                }
            }
        }
    }

    @Override
    public long getCatalogId() {
        return catalog.getId();
    }

    private long effectiveRemoteTableId() {
        return remoteTableId != -1L ? remoteTableId : getId();
    }

    @Override
    public Object getPartitionMetaVersion(CatalogRelation scan) {
        if (remoteTopologyVersion >= 0L) {
            return remoteTopologyVersion;
        }
        return Pair.of(effectiveRemoteTableId(), new HashSet<>(getOriginPartitions(scan).keySet()));
    }

    @Override
    public long getPartitionMetaLoadTimeMillis(CatalogRelation scan) {
        // RemoteOlapTable is reconstructed per metadata refresh without a local partition-topology timestamp;
        // returning 0 aligns with external tables so remote DML writes do not starve local cache warming.
        return 0L;
    }

    @Override
    public Pair<Object, Map<Long, PartitionItem>> getOriginPartitionsWithVersion(CatalogRelation scan) {
        Map<Long, PartitionItem> partitions = new HashMap<>(getOriginPartitions(scan));
        Object version = remoteTopologyVersion >= 0L
                ? remoteTopologyVersion
                : Pair.of(effectiveRemoteTableId(), new HashSet<>(partitions.keySet()));
        return Pair.of(version, partitions);
    }

    public ImmutableMap<Long, Backend> getAllBackendsByAllCluster() {
        return Env.getCurrentEnv().getExtMetaCacheMgr()
                .doris(catalog.getId())
                .getBackends(catalog.getId());
    }
}
