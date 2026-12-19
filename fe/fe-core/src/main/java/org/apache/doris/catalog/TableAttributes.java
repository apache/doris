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

package org.apache.doris.catalog;

import org.apache.doris.catalog.constraint.Constraint;

import com.google.gson.annotations.SerializedName;

import java.util.HashMap;
import java.util.Map;

/**
 * TableAttributes contains additional information about all table
 */
public class TableAttributes {
    public static final long TABLE_INIT_VERSION = 1L;

    @SerializedName(value = "constraints")
    private final Map<String, Constraint> constraintsMap = new HashMap<>();
    @SerializedName(value = "visibleVersion")
    private volatile long visibleVersion;
    @SerializedName(value = "visibleVersionTime")
    private volatile long visibleVersionTime;

    public TableAttributes() {
        this.visibleVersion = TABLE_INIT_VERSION;
        this.visibleVersionTime = System.currentTimeMillis();
    }

    /**
     * @deprecated Constraints are now managed by ConstraintManager.
     *             This method will be removed in a future version.
     */
    @Deprecated
    public Map<String, Constraint> getConstraintsMap() {
        return constraintsMap;
    }

    public long getVisibleVersion() {
        return visibleVersion;
    }

    public long getVisibleVersionTime() {
        return visibleVersionTime;
    }

    public synchronized boolean updateVisibleVersionAndTime(long visibleVersion, long visibleVersionTime) {
        // 1. Keep <= TABLE_INIT_VERSION guard for legacy EditLog (0) and old Image deserialization (0).
        // 2. Enforce monotonicity to prevent out-of-order updates from regressing visibleVersion.
        if (visibleVersion <= TABLE_INIT_VERSION || visibleVersion < this.visibleVersion) {
            return false;
        }
        if (visibleVersion == this.visibleVersion) {
            if (visibleVersionTime > this.visibleVersionTime) {
                this.visibleVersionTime = visibleVersionTime;
                return true;
            }
            return false;
        }
        this.visibleVersion = visibleVersion;
        this.visibleVersionTime = visibleVersionTime;
        return true;
    }

    public long getNextVersion() {
        return visibleVersion + 1;
    }

    public void resetVisibleVersion() {
        this.visibleVersion = TABLE_INIT_VERSION;
        this.visibleVersionTime = System.currentTimeMillis();
    }
}
