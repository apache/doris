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

package org.apache.doris.mysql.privilege;

import com.google.common.base.Preconditions;

import java.util.function.UnaryOperator;

/*
 * TablePrivTable saves all table level privs
 */
public class TablePrivTable extends PrivTable {

    /*
     * Return first priv which match the user@host on ctl.db.tbl The returned priv will
     * be saved in 'savedPrivs'.
     */
    public void getPrivs(String ctl, String db, String tbl, PrivBitSet savedPrivs) {
        getPrivs(ctl, db, tbl, savedPrivs, null);
    }

    void getPrivs(String ctl, String db, String tbl, PrivBitSet savedPrivs, UnaryOperator<String> tableNameKey) {
        String lookupKey = tableNameKey == null ? null : tableNameKey.apply(tbl);
        for (PrivEntry entry : entries) {
            TablePrivEntry tblPrivEntry = (TablePrivEntry) entry;
            // check catalog
            if (!tblPrivEntry.isAnyCtl() && !tblPrivEntry.getCtlPattern().match(ctl)) {
                continue;
            }

            // check db
            Preconditions.checkState(!tblPrivEntry.isAnyDb());
            if (!tblPrivEntry.getDbPattern().match(db)) {
                continue;
            }

            if (tableNameKey == null) {
                if (tblPrivEntry.getTblPattern().match(tbl)) {
                    savedPrivs.or(tblPrivEntry.getPrivSet());
                    return;
                }
            } else if (!tblPrivEntry.isAnyTbl() && lookupKey.equals(tableNameKey.apply(tblPrivEntry.getOrigTbl()))) {
                // TablePattern routes wildcard table grants through the database privilege table.
                // Multiple grant spellings can designate the same table. All of their grants apply.
                savedPrivs.or(tblPrivEntry.getPrivSet());
            }
        }
    }

    public boolean hasPrivsOfCatalog(String ctl) {
        for (PrivEntry entry : entries) {
            TablePrivEntry tblPrivEntry = (TablePrivEntry) entry;
            // check catalog
            Preconditions.checkState(!tblPrivEntry.isAnyCtl());
            if (tblPrivEntry.getCtlPattern().match(ctl)) {
                return true;
            }
        }
        return false;
    }

    public boolean hasPrivsOfDb(String ctl, String db) {
        for (PrivEntry entry : entries) {
            TablePrivEntry
                    tblPrivEntry = (TablePrivEntry) entry;

            // check catalog
            Preconditions.checkState(!tblPrivEntry.isAnyCtl());
            if (!tblPrivEntry.getCtlPattern().match(ctl)) {
                continue;
            }

            // check db
            Preconditions.checkState(!tblPrivEntry.isAnyDb());
            if (!tblPrivEntry.getDbPattern().match(db)) {
                continue;
            }

            return true;
        }
        return false;
    }

    public boolean hasClusterPriv(String clusterName) {
        for (PrivEntry entry : entries) {
            TablePrivEntry tblPrivEntry = (TablePrivEntry) entry;
            if (tblPrivEntry.getOrigDb().startsWith(clusterName)) {
                return true;
            }
        }
        return false;
    }
}
