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

package org.apache.doris.connector;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.datasource.scan.FederationBackendPolicy;
import org.apache.doris.system.Backend;

import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

/** Search admission and split planning use the same statement-scoped eligible backends. */
public final class ConnectorBackendCapabilities {
    private ConnectorBackendCapabilities() {
    }

    public static Set<String> current() {
        try {
            return intersect(FederationBackendPolicy.getQueryAvailableBackends());
        } catch (UserException e) {
            throw new DorisConnectorException(e.getMessage(), e);
        }
    }

    // Assignment can pick any eligible backend after planning, including during a rolling upgrade.
    public static void requireNativeAvro(Iterable<Backend> backends) throws AnalysisException {
        if (!intersect(backends).contains("native-avro-reader")) {
            throw new AnalysisException("Avro reads require native-avro-reader support on all selected backends");
        }
    }

    public static Set<String> intersect(Iterable<Backend> backends) {
        Set<String> common = null;
        for (Backend backend : backends) {
            if (common == null) {
                common = new HashSet<>(backend.getConnectorCapabilities());
            } else {
                common.retainAll(backend.getConnectorCapabilities());
            }
        }
        return common == null ? Collections.emptySet() : common;
    }
}
