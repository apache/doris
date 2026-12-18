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

package org.apache.doris.connector.spi;

import java.util.Map;

/** Immutable Hadoop and native-reader properties derived from the same storage binding. */
public final class ResolvedStorage {
    private final Map<String, String> hadoopProperties;
    private final Map<String, String> backendProperties;

    public ResolvedStorage(Map<String, String> hadoopProperties, Map<String, String> backendProperties) {
        this.hadoopProperties = Map.copyOf(hadoopProperties);
        this.backendProperties = Map.copyOf(backendProperties);
    }

    public Map<String, String> getHadoopProperties() {
        return hadoopProperties;
    }

    public Map<String, String> getBackendProperties() {
        return backendProperties;
    }
}
