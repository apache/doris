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

package org.apache.doris.insertoverwrite;

import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.info.PartitionNamesInfo;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.doris.RemoteOlapTable;
import org.apache.doris.nereids.trees.plans.commands.info.AddPartitionLikeOp;
import org.apache.doris.nereids.trees.plans.commands.info.DropPartitionOp;
import org.apache.doris.nereids.trees.plans.commands.info.ReplacePartitionOp;

import com.google.common.collect.Maps;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class InsertOverwriteUtil {
    private static final Logger LOG = LogManager.getLogger(InsertOverwriteUtil.class);

    /**
     * add temp partitions
     *
     * @param tableIf
     * @param partitionNames
     * @param tempPartitionNames
     * @throws DdlException
     */
    public static void addTempPartitions(TableIf tableIf, List<String> partitionNames,
                                         List<String> tempPartitionNames) throws DdlException {
        if (tableIf instanceof RemoteOlapTable) {
            ((RemoteOlapTable) tableIf).getCatalog().getFeServiceClient().addPartitions(
                    InternalCatalog.INTERNAL_CATALOG_NAME, ((RemoteOlapTable) tableIf).getDBName(),
                    tableIf.getName(), partitionNames, tempPartitionNames, true);
        } else if (tableIf instanceof OlapTable) {
            for (int i = 0; i < partitionNames.size(); i++) {
                Env.getCurrentEnv().addPartitionLike((Database) tableIf.getDatabase(), tableIf.getName(),
                    new AddPartitionLikeOp(tempPartitionNames.get(i), partitionNames.get(i), true));
                LOG.info("successfully add temp partition [{}] for [{}]", tempPartitionNames.get(i), tableIf.getName());
            }
        }
    }

    /**
     * replace partitions
     *
     * @param olapTable
     * @param partitionNames
     * @param tempPartitionNames
     * @throws DdlException
     */
    public static void replacePartition(TableIf olapTable, List<String> partitionNames,
            List<String> tempPartitionNames) throws DdlException {
        replacePartition(olapTable, partitionNames, tempPartitionNames, false);
    }

    public static void replacePartition(TableIf olapTable, List<String> partitionNames,
            List<String> tempPartitionNames, boolean isForce) throws DdlException {
        if (olapTable instanceof RemoteOlapTable) {
            ((RemoteOlapTable) olapTable).getCatalog().getFeServiceClient().replacePartitions(
                    InternalCatalog.INTERNAL_CATALOG_NAME, ((RemoteOlapTable) olapTable).getDBName(),
                    olapTable.getName(), partitionNames, tempPartitionNames, isForce);
        } else if (olapTable instanceof OlapTable) {
            try {
                if (!olapTable.writeLockIfExist()) {
                    return;
                }
                // Filter out partitions that were deleted between the snapshot time and now.
                // The write lock is held here, so this check and the subsequent replace are atomic.
                // The temp partition list is kept as-is so all written data remains visible.
                List<String> validPartitionNames = new ArrayList<>();
                for (int i = 0; i < partitionNames.size(); i++) {
                    if (((OlapTable) olapTable).checkPartitionNameExist(partitionNames.get(i), false)) {
                        validPartitionNames.add(partitionNames.get(i));
                    } else {
                        LOG.warn("partition [{}] has been deleted before replace, skipping", partitionNames.get(i));
                    }
                }
                Map<String, String> properties = Maps.newHashMap();
                properties.put(PropertyAnalyzer.PROPERTIES_USE_TEMP_PARTITION_NAME, "false");
                properties.put(PropertyAnalyzer.PROPERTIES_STRICT_RANGE, "false");
                ReplacePartitionOp replacePartitionOp = new ReplacePartitionOp(
                        new PartitionNamesInfo(false, validPartitionNames),
                        new PartitionNamesInfo(true, tempPartitionNames), isForce, properties);
                if (replacePartitionOp.getTempPartitionNames().isEmpty()) {
                    return;
                }
                Env.getCurrentEnv()
                        .replaceTempPartition((Database) olapTable.getDatabase(),
                                (OlapTable) olapTable, replacePartitionOp);
            } finally {
                olapTable.writeUnlock();
            }
        }
    }

    /**
     * generate temp partitionName. must keep same order.
     *
     * @param partitionNames
     * @return
     */
    public static List<String> generateTempPartitionNames(List<String> partitionNames) {
        long threadId = Thread.currentThread().getId();
        // Adding thread ID as a prefix is to avoid mutual interference
        // when different threads perform insert overwrite on the same partition simultaneously.
        // Even if the insert overwrite execution fails/cancels,
        // the generated temporary partition will be deleted,
        // so there will be no problem generating temporary partitions with the same name in a single thread
        String prefix = "iot_temp_" + threadId + "_";
        List<String> tempPartitionNames = new ArrayList<String>(partitionNames.size());
        for (String partitionName : partitionNames) {
            String tempPartitionName = prefix + partitionName;
            if (tempPartitionName.length() > 50) {
                tempPartitionName = tempPartitionName.substring(0, 30) + Math.abs(Objects.hash(tempPartitionName))
                        + "_" + System.currentTimeMillis();
            }
            tempPartitionNames.add(tempPartitionName);
        }
        return tempPartitionNames;
    }

    /** Keep auto-detect replacement names unique while committed tasks wait for recovery. */
    public static List<String> generateTempPartitionNames(long groupId, List<Long> partitionIds) {
        List<String> names = new ArrayList<>(partitionIds.size());
        for (long partitionId : partitionIds) {
            // Both IDs are positive longs. Even two 19-digit IDs fit the 50-character limit.
            // A later group on the same RPC thread must not clean this group's retained data.
            names.add("iot_temp_g_" + groupId + "_" + partitionId);
        }
        return names;
    }

    /**
     * drop temp partitions
     *
     * @param olapTable
     * @param tempPartitionNames
     * @return
     */
    public static boolean dropPartitions(TableIf olapTable, List<String> tempPartitionNames) {
        if (olapTable instanceof RemoteOlapTable) {
            RemoteOlapTable remoteTable = (RemoteOlapTable) olapTable;
            return remoteTable.getCatalog().getFeServiceClient().dropPartitions(InternalCatalog.INTERNAL_CATALOG_NAME,
                    remoteTable.getDBName(), olapTable.getName(), tempPartitionNames, true, true);
        } else if (olapTable instanceof OlapTable) {
            try {
                if (!olapTable.writeLockIfExist()) {
                    return true;
                }
                for (String partitionName : tempPartitionNames) {
                    if (((OlapTable) olapTable).getPartition(partitionName, true) == null) {
                        continue;
                    }
                    Env.getCurrentEnv().dropPartition(
                            (Database) olapTable.getDatabase(), (OlapTable) olapTable,
                            new DropPartitionOp(true, partitionName, true, true));
                    LOG.info("successfully drop temp partition [{}] for [{}]", partitionName, olapTable.getName());
                }
            } catch (DdlException e) {
                LOG.info("drop partition failed for [{}]", olapTable.getName(), e);
                return false;
            } finally {
                olapTable.writeUnlock();
            }
        }
        return true;
    }
}
